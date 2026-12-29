// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uploadstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/node"
	postagetesting "github.com/ethersphere/bee/v2/pkg/postage/testing"
	"github.com/ethersphere/bee/v2/pkg/storage"
	chunktesting "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploadstore"
	"github.com/syndtr/goleveldb/leveldb"
)

func open(t *testing.T, path string) *uploadstore.Store {
	t.Helper()
	s, err := uploadstore.Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newStore(t *testing.T) *uploadstore.Store {
	t.Helper()
	s := open(t, "")
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func newTag(t *testing.T, s node.Uploads) uint64 {
	t.Helper()
	tag, err := s.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	return tag.TagID
}

func start(t *testing.T, s node.Uploads, tag uint64) storer.PutterSession {
	t.Helper()
	u, err := s.Upload(context.Background(), false, tag)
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

func done(t *testing.T, u storer.PutterSession, addr swarm.Address) {
	t.Helper()
	if err := u.Done(addr); err != nil {
		t.Fatal(err)
	}
}

func cleanup(t *testing.T, u storer.PutterSession) {
	t.Helper()
	if err := u.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func pending(t *testing.T, s *uploadstore.Store) []uploadstore.PendingChunk {
	t.Helper()
	var all []uploadstore.PendingChunk
	err := s.IteratePending(context.Background(), func(p uploadstore.PendingChunk) (bool, error) {
		all = append(all, p)
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// wantPending checks that exactly the chunks wait to be pushed, in order,
// with their data and stamps.
func wantPending(t *testing.T, s *uploadstore.Store, want ...swarm.Chunk) {
	t.Helper()
	have := pending(t, s)
	if len(have) != len(want) {
		t.Fatalf("have %d pending chunks, want %d", len(have), len(want))
	}
	for i := range want {
		wantChunk(t, have[i].Chunk, want[i])
	}
}

func wantChunk(t *testing.T, have, want swarm.Chunk) {
	t.Helper()
	if !have.Equal(want) {
		t.Fatalf("have chunk %s, want %s", have, want)
	}
	h, err := have.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	w, err := want.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(h, w) {
		t.Fatalf("chunk %s has another stamp", have)
	}
}

func wantGone(t *testing.T, s *uploadstore.Store, chunks ...swarm.Chunk) {
	t.Helper()
	for _, ch := range chunks {
		if _, err := s.Get(context.Background(), ch.Address()); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("get dropped chunk: have error %v, want %v", err, storage.ErrNotFound)
		}
	}
}

// counts prints a tag's fields; its own String is only the ID.
func counts(t storer.SessionInfo) string {
	return fmt.Sprintf("ID %d, split %d, seen %d, stored %d, sent %d, synced %d, address %s", t.TagID, t.Split, t.Seen, t.Stored, t.Sent, t.Synced, t.Address)
}

func wantTag(t *testing.T, s node.Uploads, id, split, seen, synced uint64, addr swarm.Address) {
	t.Helper()
	tag, err := s.Session(id)
	if err != nil {
		t.Fatal(err)
	}
	if tag.TagID != id || tag.Split != split || tag.Seen != seen || tag.Synced != synced || !tag.Address.Equal(addr) {
		t.Fatalf("have tag %s, want ID %d, split %d, seen %d, synced %d, address %s", counts(tag), id, split, seen, synced, addr)
	}
}

// TestAsBee runs the same uploads on bee's store and on the envelope's.
func TestAsBee(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		open func(*testing.T) node.Uploads
	}{
		{"bee", func(t *testing.T) node.Uploads {
			t.Helper()
			db, err := storer.New(context.Background(), "", nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			return db
		}},
		{"envelope", func(t *testing.T) node.Uploads { t.Helper(); return newStore(t) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()

			t.Run("list tags", func(t *testing.T) {
				t.Parallel()
				s := tc.open(t)
				for i := uint64(1); i <= 1005; i++ {
					if id := newTag(t, s); id != i {
						t.Fatalf("have tag %d, want %d", id, i)
					}
				}
				for _, l := range []struct {
					after         uint64
					offset, limit int
					want          []uint64
				}{
					{0, 0, 5, []uint64{1, 10, 100, 1000, 1001}},
					{0, 3, 2, []uint64{1000, 1001}},
					{0, -1, 1, []uint64{1}},
					{0, 0, 0, nil},
					{0, 0, -1, nil},
					{0, 2000, 3, nil},
					{1005, 0, 2, []uint64{101, 102}},
					{1005, 1, 2, []uint64{102, 103}},
					{99, 0, 2, []uint64{990, 991}},
					{999, 0, 2, nil},
					{10000, 0, 2, []uint64{1001, 1002}}, // no such tag
				} {
					tags, err := s.ListSessions(ctx, l.after, l.offset, l.limit)
					if err != nil {
						t.Fatal(err)
					}
					ids := make([]uint64, 0, len(tags))
					for _, tag := range tags {
						ids = append(ids, tag.TagID)
					}
					if !slices.Equal(ids, l.want) {
						t.Errorf("list after %d, offset %d, limit %d: have %v, want %v", l.after, l.offset, l.limit, ids, l.want)
					}
				}
				tags, err := s.ListSessions(ctx, 0, 0, 5000)
				if err != nil {
					t.Fatal(err)
				}
				if len(tags) != 1000 {
					t.Errorf("have a page of %d tags, want 1000", len(tags))
				}
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				if _, err := s.ListSessions(canceled, 0, 0, 1); !errors.Is(err, context.Canceled) {
					t.Errorf("have error %v, want %v", err, context.Canceled)
				}
			})

			t.Run("tags", func(t *testing.T) {
				t.Parallel()
				s := tc.open(t)
				id := newTag(t, s)
				tag, err := s.Session(id)
				if err != nil {
					t.Fatal(err)
				}
				if tag.StartedAt == 0 {
					t.Error("tag has no start time")
				}
				wantTag(t, s, id, 0, 0, 0, swarm.ZeroAddress)
				for range 2 {
					if err := s.DeleteSession(id); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := s.Session(id); !errors.Is(err, storage.ErrNotFound) {
					t.Errorf("deleted tag: have error %v, want %v", err, storage.ErrNotFound)
				}
				if _, err := s.Upload(ctx, false, id); !errors.Is(err, storage.ErrNotFound) {
					t.Errorf("upload to deleted tag: have error %v, want %v", err, storage.ErrNotFound)
				}
				if _, err := s.Upload(ctx, false, 0); err == nil {
					t.Error("upload without a tag: no error")
				}
				if next := newTag(t, s); next != id+1 {
					t.Errorf("have tag %d after deleting %d, want a new ID", next, id)
				}
			})

			t.Run("upload", func(t *testing.T) {
				t.Parallel()
				s := tc.open(t)
				id := newTag(t, s)
				chunks := chunktesting.GenerateTestRandomChunks(6)

				u := start(t, s, id)
				put(t, u, chunks[:3]...)
				put(t, u, chunks[:2]...)
				wantTag(t, s, id, 0, 0, 0, swarm.ZeroAddress) // counted at the end
				done(t, u, chunks[0].Address())
				wantTag(t, s, id, 5, 2, 0, chunks[0].Address())
				done(t, u, chunks[1].Address()) // again: ignored
				cleanup(t, u)                   // after done: ignored
				wantTag(t, s, id, 5, 2, 0, chunks[0].Address())
				if err := u.Put(ctx, chunks[5]); err == nil {
					t.Error("put after done: no error")
				}

				u = start(t, s, id) // counts add up, no address keeps the old one
				put(t, u, chunks[2:4]...)
				done(t, u, swarm.ZeroAddress)
				wantTag(t, s, id, 7, 3, 0, chunks[0].Address())

				u = start(t, s, id) // dropped: not counted
				put(t, u, chunks[4])
				cleanup(t, u)
				wantTag(t, s, id, 7, 3, 0, chunks[0].Address())

				u = start(t, s, id) // an encrypted reference is kept without its key
				ref := swarm.NewAddress(append(slices.Clone(chunks[1].Address().Bytes()), chunks[2].Address().Bytes()...))
				done(t, u, ref)
				wantTag(t, s, id, 7, 3, 0, chunks[1].Address())

				u = start(t, s, id) // the tag may go during the upload
				put(t, u, chunks[5])
				if err := s.DeleteSession(id); err != nil {
					t.Fatal(err)
				}
				done(t, u, chunks[5].Address())
			})
		})
	}
}

func TestPending(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	chunks := chunktesting.GenerateTestRandomChunks(1000)

	first, second, third := start(t, s, newTag(t, s)), start(t, s, newTag(t, s)), start(t, s, newTag(t, s))
	put(t, first, chunks[:300]...)
	put(t, second, chunks[300:700]...)
	put(t, third, chunks[700:]...)
	wantPending(t, s)

	done(t, first, swarm.ZeroAddress)
	done(t, third, swarm.ZeroAddress)
	wantPending(t, s, append(slices.Clone(chunks[:300]), chunks[700:]...)...)
	done(t, second, swarm.ZeroAddress)
	wantPending(t, s, chunks...)
	for i, p := range pending(t, s) {
		want := uint64(1)
		if i >= 700 {
			want = 3
		} else if i >= 300 {
			want = 2
		}
		if p.TagID != want {
			t.Fatalf("chunk %d has tag %d, want %d", i, p.TagID, want)
		}
	}

	t.Run("stop", func(t *testing.T) {
		n := 0
		err := s.IteratePending(context.Background(), func(uploadstore.PendingChunk) (bool, error) {
			n++
			return n == 260, nil
		})
		if err != nil || n != 260 {
			t.Errorf("have %d chunks and error %v, want 260", n, err)
		}
		fail := errors.New("fail")
		if err := s.IteratePending(context.Background(), func(uploadstore.PendingChunk) (bool, error) { return false, fail }); !errors.Is(err, fail) {
			t.Errorf("have error %v, want %v", err, fail)
		}
		ctx, cancel := context.WithCancel(context.Background())
		err = s.IteratePending(ctx, func(uploadstore.PendingChunk) (bool, error) { cancel(); return false, nil })
		if !errors.Is(err, context.Canceled) {
			t.Errorf("have error %v, want %v", err, context.Canceled)
		}
	})

	t.Run("report while iterating", func(t *testing.T) {
		n := 0
		err := s.IteratePending(context.Background(), func(p uploadstore.PendingChunk) (bool, error) {
			n++
			return false, s.Report(p, storage.ChunkSynced)
		})
		if err != nil || n != len(chunks) {
			t.Errorf("have %d chunks and error %v, want %d", n, err, len(chunks))
		}
		wantPending(t, s)
		wantGone(t, s, chunks...)
	})
}

func TestReady(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	want := func(ready bool, when string) {
		t.Helper()
		select {
		case <-s.Ready():
			if !ready {
				t.Errorf("signal %s", when)
			}
		default:
			if ready {
				t.Errorf("no signal %s", when)
			}
		}
	}
	id := newTag(t, s)
	a, b, dropped := start(t, s, id), start(t, s, id), start(t, s, id)
	put(t, a, chunktesting.GenerateTestRandomChunk())
	cleanup(t, dropped)
	want(false, "before an upload is done")
	done(t, a, swarm.ZeroAddress)
	done(t, b, swarm.ZeroAddress)
	want(true, "after uploads are done")
	want(false, "the second time")
}

func TestReport(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := newTag(t, s)
	chunks := chunktesting.GenerateTestRandomChunks(5)
	u := start(t, s, id)
	put(t, u, chunks...)
	done(t, u, chunks[0].Address())

	report := func(p uploadstore.PendingChunk, state storage.ChunkState) {
		t.Helper()
		if err := s.Report(p, state); err != nil {
			t.Fatal(err)
		}
	}
	all := pending(t, s)
	isPending := func(want bool) {
		t.Helper()
		if have, err := s.IsPending(all[0]); err != nil || have != want {
			t.Errorf("is pending: have %v and error %v, want %v", have, err, want)
		}
	}
	report(all[0], storage.ChunkSent)
	wantPending(t, s, chunks...) // sent is not the end of it
	isPending(true)
	report(all[0], storage.ChunkSynced)
	isPending(false)
	report(all[0], storage.ChunkSynced) // again: ignored
	report(all[1], storage.ChunkStored)
	report(all[2], storage.ChunkCouldNotSync)
	wantPending(t, s, chunks[3:]...)
	wantGone(t, s, chunks[:3]...)

	tag, err := s.Session(id)
	if err != nil {
		t.Fatal(err)
	}
	if tag.Split != 5 || tag.Sent != 1 || tag.Stored != 1 || tag.Synced != 2 {
		t.Errorf("have tag %s, want split 5, sent 1, stored 1, synced 2", counts(tag))
	}

	// Without its tag, a chunk is still dropped, and the tag stays gone.
	if err := s.DeleteSession(id); err != nil {
		t.Fatal(err)
	}
	report(all[3], storage.ChunkSynced)
	wantPending(t, s, chunks[4])
	if _, err := s.Session(id); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("have error %v, want %v", err, storage.ErrNotFound)
	}

	// Once pushed, a chunk can be uploaded again.
	u = start(t, s, newTag(t, s))
	put(t, u, chunks[0])
	done(t, u, swarm.ZeroAddress)
	wantPending(t, s, chunks[4], chunks[0])
}

// TestSessionsUnderOneTag checks that uploads under one tag end on their own.
func TestSessionsUnderOneTag(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := newTag(t, s)
	chunks := chunktesting.GenerateTestRandomChunks(3)

	kept, dropped := start(t, s, id), start(t, s, id)
	put(t, dropped, chunks[0], chunks[1])
	put(t, kept, chunks[0], chunks[2]) // chunks[0] is not safe in the other one
	done(t, kept, chunks[2].Address())
	wantPending(t, s, chunks[0], chunks[2]) // not those of the open one
	cleanup(t, dropped)
	cleanup(t, dropped)
	wantPending(t, s, chunks[0], chunks[2])
	wantGone(t, s, chunks[1])
	wantTag(t, s, id, 2, 0, 0, chunks[2].Address())

	if err := dropped.Put(context.Background(), chunks[1]); !errors.Is(err, uploadstore.ErrSessionEnded) {
		t.Errorf("put after cleanup: have error %v, want %v", err, uploadstore.ErrSessionEnded)
	}
	if err := dropped.Done(chunks[1].Address()); !errors.Is(err, uploadstore.ErrSessionEnded) {
		t.Errorf("done after cleanup: have error %v, want %v", err, uploadstore.ErrSessionEnded)
	}
}

func TestSameChunk(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := newTag(t, s)
	ch := chunktesting.GenerateTestRandomChunk()
	again := func(stamp swarm.Stamp) swarm.Chunk { // WithStamp changes the chunk itself
		return swarm.NewChunk(ch.Address(), ch.Data()).WithStamp(stamp)
	}
	other := again(postagetesting.MustNewStamp()) // another batch
	restamped := again(postagetesting.MustNewBatchStamp(ch.Stamp().BatchID()))

	u := start(t, s, id)
	put(t, u, ch, other, restamped)
	done(t, u, ch.Address())
	wantTag(t, s, id, 3, 1, 0, ch.Address())
	wantPending(t, s, ch, other)

	// The chunk is there until its last copy is pushed.
	for _, p := range pending(t, s) {
		if have, err := s.Get(context.Background(), ch.Address()); err != nil || !have.Equal(ch) {
			t.Fatalf("get: have %v and error %v", have, err)
		}
		if err := s.Report(p, storage.ChunkSynced); err != nil {
			t.Fatal(err)
		}
	}
	wantGone(t, s, ch)
}

func TestSingleOwnerChunk(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ch := chunktesting.GenerateTestRandomSoChunk(t, chunktesting.GenerateTestRandomChunk()).WithStamp(postagetesting.MustNewStamp())
	u := start(t, s, newTag(t, s))
	put(t, u, ch)
	done(t, u, ch.Address())
	wantPending(t, s, ch)
}

func TestGet(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ch := chunktesting.GenerateTestRandomChunk()
	wantGone(t, s, ch)
	u := start(t, s, newTag(t, s))
	put(t, u, ch)
	have, err := s.Get(context.Background(), ch.Address()) // before done
	if err != nil {
		t.Fatal(err)
	}
	wantChunk(t, have, ch)
	if _, err := s.Get(context.Background(), swarm.NewAddress(ch.Address().Bytes()[:4])); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("part of an address: have error %v, want %v", err, storage.ErrNotFound)
	}
}

func TestRefused(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := newTag(t, s)
	if _, err := s.Upload(context.Background(), true, id); !errors.Is(err, uploadstore.ErrPinNotSupported) {
		t.Errorf("pin: have error %v, want %v", err, uploadstore.ErrPinNotSupported)
	}
	u := start(t, s, id)
	ch := chunktesting.GenerateTestRandomChunk()
	if err := u.Put(context.Background(), swarm.NewChunk(ch.Address(), ch.Data())); err == nil {
		t.Error("put without a stamp: no error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := u.Put(ctx, ch); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled put: have error %v, want %v", err, context.Canceled)
	}
	done(t, u, swarm.ZeroAddress)
	wantTag(t, s, id, 0, 0, 0, swarm.ZeroAddress)
	wantPending(t, s)
}

// TestReopen checks what outlives a restart: tags, their counter and the
// uploads that are done, but nothing of an upload that is not.
func TestReopen(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "uploads")
	chunks := chunktesting.GenerateTestRandomChunks(2500)

	s := open(t, path)
	id := newTag(t, s)
	u := start(t, s, id)
	put(t, u, chunks[:10]...)
	done(t, u, chunks[0].Address())
	unfinished := start(t, s, id)
	put(t, unfinished, chunks[10:]...) // more than one write to clean up
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := unfinished.Cleanup(); err == nil {
		t.Error("cleanup in a closed store: no error")
	}

	for range 2 {
		s = open(t, path)
		wantTag(t, s, id, 10, 0, 0, chunks[0].Address())
		wantPending(t, s, chunks[:10]...)
		wantGone(t, s, chunks[10:]...)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}

	s = open(t, path)
	if next := newTag(t, s); next != id+1 {
		t.Errorf("have tag %d, want %d", next, id+1)
	}
	u = start(t, s, id) // must not run into the chunks of the earlier ones
	put(t, u, chunks[10:20]...)
	done(t, u, swarm.ZeroAddress)
	wantPending(t, s, chunks[:20]...)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Nothing is left behind once all is pushed and the tags are deleted.
	s = open(t, path)
	for _, p := range pending(t, s) {
		if err := s.Report(p, storage.ChunkSynced); err != nil {
			t.Fatal(err)
		}
	}
	for _, tag := range []uint64{id, id + 1} {
		if err := s.DeleteSession(tag); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := leveldb.OpenFile(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	it := db.NewIterator(nil, nil)
	var keys []string
	for it.Next() {
		keys = append(keys, string(it.Key()))
	}
	it.Release()
	if want := []string{"next/session", "next/tag", "version"}; !slices.Equal(keys, want) {
		t.Errorf("have keys %q left, want %q", keys, want)
	}

	// A store of a later version is refused, not misread.
	if err := db.Put([]byte("version"), []byte{0, 0, 0, 0, 0, 0, 0, 99}, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err := uploadstore.Open(path, 1); err == nil {
		_ = s.Close()
		t.Error("open a store of an unknown version: no error")
	}
}

// copyStore copies the files of a store that is open, but for LevelDB's lock
// file, which holds nothing and can't be read on Windows while it is locked.
func copyStore(t *testing.T, from, to string) {
	t.Helper()
	files, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(to, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.Name() == "LOCK" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(from, f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, f.Name()), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCrash opens a copy of the store's files taken while it was running, as
// a killed process leaves them.
func TestCrash(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	chunks := chunktesting.GenerateTestRandomChunks(50)

	s := open(t, filepath.Join(dir, "running"))
	defer s.Close()
	id := newTag(t, s)
	u := start(t, s, id)
	put(t, u, chunks[:20]...)
	done(t, u, chunks[0].Address())
	put(t, start(t, s, id), chunks[20:]...)
	copyStore(t, filepath.Join(dir, "running"), filepath.Join(dir, "crashed"))

	crashed := open(t, filepath.Join(dir, "crashed"))
	defer crashed.Close()
	wantTag(t, crashed, id, 20, 0, 0, chunks[0].Address())
	wantPending(t, crashed, chunks[:20]...)
	wantGone(t, crashed, chunks[20:]...)
}

// TestConcurrent runs uploads that end either way, over shared chunks and
// one tag, while pending chunks are pushed.
func TestConcurrent(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := newTag(t, s)
	shared := chunktesting.GenerateTestRandomChunks(20)

	pushed := make(map[string]struct{}) // guarded by one pusher at a time
	push := func() {
		err := s.IteratePending(context.Background(), func(p uploadstore.PendingChunk) (bool, error) {
			pushed[p.Chunk.Address().ByteString()] = struct{}{}
			return false, s.Report(p, storage.ChunkSynced)
		})
		if err != nil {
			t.Error(err)
		}
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				push()
			}
		}
	}()

	const uploads, own = 16, 30
	want := make([][]swarm.Chunk, uploads)
	var wg sync.WaitGroup
	for i := range uploads {
		chunks := append(chunktesting.GenerateTestRandomChunks(own), shared...)
		if i%2 == 0 {
			want[i] = chunks
		}
		wg.Go(func() {
			u, err := s.Upload(context.Background(), false, id)
			if err != nil {
				t.Error(err)
				return
			}
			for _, ch := range chunks {
				if err := u.Put(context.Background(), ch); err != nil {
					t.Error(err)
				}
			}
			end := u.Cleanup
			if want[i] != nil {
				end = func() error { return u.Done(chunks[0].Address()) }
			}
			if err := end(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(stop)
	<-stopped
	push()

	for i, chunks := range want {
		for _, ch := range chunks {
			if _, ok := pushed[ch.Address().ByteString()]; !ok {
				t.Fatalf("a chunk of upload %d was not pushed", i)
			}
		}
	}
	if len(pushed) != uploads/2*own+len(shared) {
		t.Errorf("have %d chunks pushed, want %d: some of a dropped upload", len(pushed), uploads/2*own+len(shared))
	}
	tag, err := s.Session(id)
	if err != nil {
		t.Fatal(err)
	}
	if tag.Split != uploads/2*(own+uint64(len(shared))) || tag.Synced != tag.Split-tag.Seen {
		t.Errorf("have tag %s, want split %d and synced all but the seen", counts(tag), uploads/2*(own+len(shared)))
	}
}

func BenchmarkPut(b *testing.B) {
	s, err := uploadstore.Open(b.TempDir(), 1)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	tag, err := s.NewSession()
	if err != nil {
		b.Fatal(err)
	}
	u, err := s.Upload(context.Background(), false, tag.TagID)
	if err != nil {
		b.Fatal(err)
	}
	chunks := chunktesting.GenerateTestRandomChunks(b.N)
	b.SetBytes(swarm.ChunkSize)
	b.ResetTimer()
	for _, ch := range chunks {
		if err := u.Put(context.Background(), ch); err != nil {
			b.Fatal(err)
		}
	}
	if err := u.Done(swarm.ZeroAddress); err != nil {
		b.Fatal(err)
	}
}

func TestFirstTag(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "uploads")
	for _, o := range []struct{ first, want uint64 }{
		{0, 1}, // IDs are never 0
		{100, 100},
		{100, 101},
		{50, 102}, // never one given out before
	} {
		s, err := uploadstore.Open(path, o.first)
		if err != nil {
			t.Fatal(err)
		}
		if id := newTag(t, s); id != o.want {
			t.Errorf("first tag %d: have tag %d, want %d", o.first, id, o.want)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
