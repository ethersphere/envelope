// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package uploadstore is the envelope's own store for deferred uploads: it
// keeps the stamped chunks of an upload on disk until they are pushed to the
// network, and the tags that count them. It is to replace the node's upload
// store (node.Uploads), whose interface it implements, except for pinned
// uploads; nothing uses it yet.
//
// An upload is a session: its chunks are not pending until Done, and Cleanup
// drops them. Unlike bee, which marks the tag of an unfinished upload, the
// store keeps track of each session on its own, so that several uploads can
// run under one tag, and dropping one never takes a chunk from another.
//
// Everything is in one LevelDB, chunk data included, so that each change is
// one atomic write and a crash leaves nothing to repair but the sessions
// that were open, which Open drops. Done syncs to disk: once it returned,
// the upload outlives a power loss.
package uploadstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/syndtr/goleveldb/leveldb"
	ldberrors "github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/opt"
	ldbstorage "github.com/syndtr/goleveldb/leveldb/storage"
	"github.com/syndtr/goleveldb/leveldb/util"
)

// The store's keys. Numbers in keys are big endian, so they sort by value.
//
//	version                     schema version
//	next/tag, next/session      last ID given out
//	tag/<decimal tag ID>        tag; decimal so that tags list in bee's order
//	open/<session>              a session that has not ended
//	chunk/<session><n>          the session's n-th chunk: tag, address, stamp, data
//	addr/<address><batch><session>  n of that chunk
const (
	keyVersion     = "version"
	keyNextTag     = "next/tag"
	keyNextSession = "next/session"
	prefixTag      = "tag/"
	prefixOpen     = "open/"
	prefixChunk    = "chunk/"
	prefixAddr     = "addr/"
)

const (
	schemaVersion = 1

	tagSize         = 7*8 + swarm.HashSize
	chunkHeaderSize = 8 + swarm.HashSize + postage.StampSize

	// maxListSessions caps a page of ListSessions, as bee's store does.
	maxListSessions = 1000
	// cleanupBatch is how many chunks one write of a cleanup drops.
	cleanupBatch = 1000
	// pendingBatch is how many pending chunks are looked up at once.
	pendingBatch = 256
)

var (
	// ErrPinNotSupported is returned for a pinned upload: pins are still in
	// the node's store.
	ErrPinNotSupported = errors.New("upload store: pinned uploads are not supported")
	// ErrSessionEnded is returned for a put in a session that has ended, and
	// for ending with Done a session that was cleaned up.
	ErrSessionEnded = errors.New("upload store: session has ended")

	errTagRequired  = errors.New("upload store: tag ID required")
	errNoStamp      = errors.New("upload store: chunk has no stamp")
	errInvalidEntry = errors.New("upload store: invalid entry")
)

var _ node.Uploads = (*Store)(nil)

// Store is the upload store. It is safe for concurrent use.
type Store struct {
	db *leveldb.DB
	// firstTag is the lowest ID a new tag gets.
	firstTag uint64
	// mu is held by every change, since each one reads what it updates.
	mu sync.Mutex
	// ready has a value once an upload was done since it was last read.
	ready chan struct{}
}

// Open opens the store in the directory path, in memory if path is empty,
// and drops the uploads that had not ended when it was last closed. New tags
// get IDs from firstTag up, so that they can be told from another store's.
func Open(path string, firstTag uint64) (*Store, error) {
	db, err := openDB(path)
	if err != nil {
		return nil, fmt.Errorf("open upload store: %w", err)
	}
	s := &Store{db: db, firstTag: firstTag, ready: make(chan struct{}, 1)}
	if err := s.checkVersion(); err != nil {
		return nil, errors.Join(fmt.Errorf("open upload store: %w", err), db.Close())
	}
	if err := s.dropOpenSessions(); err != nil {
		return nil, errors.Join(fmt.Errorf("open upload store: drop unfinished uploads: %w", err), db.Close())
	}
	return s, nil
}

func openDB(path string) (*leveldb.DB, error) {
	o := &opt.Options{
		// Chunks are 4 KB values that are soon deleted: a larger buffer
		// means fewer rewrites of them.
		WriteBuffer:            32 * opt.MiB,
		CompactionTableSize:    8 * opt.MiB,
		CompactionTotalSize:    64 * opt.MiB,
		DisableSeeksCompaction: true,
	}
	if path == "" {
		return leveldb.Open(ldbstorage.NewMemStorage(), o)
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	db, err := leveldb.OpenFile(path, o)
	if ldberrors.IsCorrupted(err) {
		return leveldb.RecoverFile(path, o)
	}
	return db, err
}

func (s *Store) checkVersion() error {
	switch v, err := s.counter(keyVersion); {
	case err != nil:
		return err
	case v == 0: // a new store
		return s.db.Put([]byte(keyVersion), be(schemaVersion), nil)
	case v != schemaVersion:
		return fmt.Errorf("unknown schema version %d", v)
	}
	return nil
}

func (s *Store) dropOpenSessions() error {
	it := s.db.NewIterator(util.BytesPrefix([]byte(prefixOpen)), nil)
	var open []uint64
	for it.Next() {
		id := it.Key()[len(prefixOpen):]
		if len(id) != 8 {
			it.Release()
			return errInvalidEntry
		}
		open = append(open, binary.BigEndian.Uint64(id))
	}
	it.Release()
	if err := it.Error(); err != nil {
		return err
	}
	for _, id := range open {
		if err := s.dropSession(id); err != nil {
			return err
		}
	}
	return nil
}

// Close closes the store. Uploads that have not ended are dropped when it is
// opened again.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Close()
}

// NewSession creates a tag.
func (s *Store) NewSession() (storer.SessionInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	last, err := s.counter(keyNextTag)
	if err != nil {
		return storer.SessionInfo{}, fmt.Errorf("new tag: %w", err)
	}
	tag := storer.SessionInfo{TagID: max(last+1, s.firstTag), StartedAt: time.Now().UnixNano()}
	b := new(leveldb.Batch)
	b.Put([]byte(keyNextTag), be(tag.TagID))
	b.Put(tagKey(tag.TagID), encodeTag(tag))
	if err := s.db.Write(b, nil); err != nil {
		return storer.SessionInfo{}, fmt.Errorf("new tag: %w", err)
	}
	return tag, nil
}

// Session returns the tag with the ID, or storage.ErrNotFound.
func (s *Store) Session(tagID uint64) (storer.SessionInfo, error) {
	v, err := s.db.Get(tagKey(tagID), nil)
	if err != nil {
		return storer.SessionInfo{}, fmt.Errorf("get tag %d: %w", tagID, notFound(err))
	}
	tag, err := decodeTag(v)
	if err != nil {
		return storer.SessionInfo{}, fmt.Errorf("get tag %d: %w", tagID, err)
	}
	return tag, nil
}

// DeleteSession deletes the tag with the ID, if there is one. The chunks
// uploaded under it are still pushed.
func (s *Store) DeleteSession(tagID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.db.Delete(tagKey(tagID), nil); err != nil {
		return fmt.Errorf("delete tag %d: %w", tagID, err)
	}
	return nil
}

// ListSessions returns up to limit tags, 1000 at most, after the tag ID
// after, skipping offset of them. Tags are in bee's order, that of their
// decimal IDs as text (1, 10, 2), and after need not exist; 0 starts from
// the first tag.
func (s *Store) ListSessions(ctx context.Context, after uint64, offset, limit int) ([]storer.SessionInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("list tags: %w", err)
	}
	limit = min(limit, maxListSessions)
	if limit <= 0 {
		return nil, nil
	}

	r := util.BytesPrefix([]byte(prefixTag))
	if after != 0 {
		r.Start = append(tagKey(after), 0) // the first key past it
	}
	it := s.db.NewIterator(r, nil)
	defer it.Release()

	var tags []storer.SessionInfo
	for len(tags) < limit && it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("list tags: %w", err)
		}
		if offset > 0 {
			offset--
			continue
		}
		tag, err := decodeTag(it.Value())
		if err != nil {
			return nil, fmt.Errorf("list tags: %w", err)
		}
		tags = append(tags, tag)
	}
	if err := it.Error(); err != nil {
		return nil, fmt.Errorf("list tags: %w", err)
	}
	return tags, nil
}

// Upload starts an upload under the tag, or returns storage.ErrNotFound if
// there is no such tag. It does not support pin.
func (s *Store) Upload(_ context.Context, pin bool, tagID uint64) (storer.PutterSession, error) {
	if pin {
		return nil, ErrPinNotSupported
	}
	if tagID == 0 {
		return nil, errTagRequired
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch has, err := s.db.Has(tagKey(tagID), nil); {
	case err != nil:
		return nil, fmt.Errorf("start upload: %w", err)
	case !has:
		return nil, fmt.Errorf("start upload: tag %d: %w", tagID, storage.ErrNotFound)
	}
	last, err := s.counter(keyNextSession)
	if err != nil {
		return nil, fmt.Errorf("start upload: %w", err)
	}
	id := last + 1
	b := new(leveldb.Batch)
	b.Put([]byte(keyNextSession), be(id))
	b.Put(openKey(id), nil)
	if err := s.db.Write(b, nil); err != nil {
		return nil, fmt.Errorf("start upload: %w", err)
	}
	return &session{store: s, id: id, tagID: tagID}, nil
}

// Get returns a stored chunk with the address, with its stamp, or
// storage.ErrNotFound. It also finds the chunks of unfinished uploads, as
// bee's store does.
func (s *Store) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	if len(addr.Bytes()) != swarm.HashSize {
		return nil, fmt.Errorf("get chunk %s: %w", addr, storage.ErrNotFound)
	}
	snap, err := s.db.GetSnapshot()
	if err != nil {
		return nil, fmt.Errorf("get chunk %s: %w", addr, err)
	}
	defer snap.Release()

	it := snap.NewIterator(util.BytesPrefix(append([]byte(prefixAddr), addr.Bytes()...)), nil)
	defer it.Release()
	if !it.Next() {
		if err := it.Error(); err != nil {
			return nil, fmt.Errorf("get chunk %s: %w", addr, err)
		}
		return nil, fmt.Errorf("get chunk %s: %w", addr, storage.ErrNotFound)
	}
	k := it.Key()
	if len(k) != len(prefixAddr)+2*swarm.HashSize+8 || len(it.Value()) != 8 {
		return nil, fmt.Errorf("get chunk %s: %w", addr, errInvalidEntry)
	}
	key := chunkKey(binary.BigEndian.Uint64(k[len(k)-8:]), binary.BigEndian.Uint64(it.Value()))
	v, err := snap.Get(key, nil)
	if err != nil {
		return nil, fmt.Errorf("get chunk %s: %w", addr, err)
	}
	ch, _, err := decodeChunk(v)
	if err != nil {
		return nil, fmt.Errorf("get chunk %s: %w", addr, err)
	}
	return ch, nil
}

// PendingChunk is a stored chunk that waits to be pushed.
type PendingChunk struct {
	Chunk swarm.Chunk // with its stamp
	TagID uint64      // the tag it was uploaded under
	key   []byte
}

// ID identifies the stored chunk: no other one in the store has or had it.
func (p PendingChunk) ID() string { return string(p.key) }

// Ready returns the channel that signals that uploads were done, so there
// may be new pending chunks. It is for one reader: a signal is read once, and
// stands for every upload done since the last one.
func (s *Store) Ready() <-chan struct{} { return s.ready }

// IteratePending calls fn with each chunk of the uploads that are done and
// not reported yet, oldest upload first, until fn returns true or an error.
// fn may block and may call Report. Chunks of uploads that end while it runs
// may be left out.
func (s *Store) IteratePending(ctx context.Context, fn func(PendingChunk) (stop bool, err error)) error {
	r := util.BytesPrefix([]byte(prefixChunk))
	for {
		// The iterator is released before fn runs: it would keep deleted
		// chunks on disk for as long as fn blocks.
		keys, err := s.pendingKeys(r)
		if err != nil {
			return fmt.Errorf("iterate pending chunks: %w", err)
		}
		if len(keys) == 0 {
			return nil
		}
		for _, key := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			v, err := s.db.Get(key, nil)
			if errors.Is(err, leveldb.ErrNotFound) {
				continue // reported meanwhile
			}
			if err != nil {
				return fmt.Errorf("iterate pending chunks: %w", err)
			}
			ch, tagID, err := decodeChunk(v)
			if err != nil {
				return fmt.Errorf("iterate pending chunks: %w", err)
			}
			if stop, err := fn(PendingChunk{Chunk: ch, TagID: tagID, key: key}); err != nil || stop {
				return err
			}
		}
		// Start again past the last key.
		r.Start = append(slices.Clone(keys[len(keys)-1]), 0)
	}
}

// pendingKeys returns the first keys in r of chunks whose session is done.
func (s *Store) pendingKeys(r *util.Range) ([][]byte, error) {
	snap, err := s.db.GetSnapshot()
	if err != nil {
		return nil, err
	}
	defer snap.Release()
	it := snap.NewIterator(r, nil)
	defer it.Release()

	var (
		keys    [][]byte
		checked uint64 // the last session found done; IDs start at 1
	)
	for ok := it.Next(); ok && len(keys) < pendingBatch; {
		id, _, err := parseChunkKey(it.Key())
		if err != nil {
			return nil, err
		}
		if id != checked {
			open, err := snap.Has(openKey(id), nil)
			if err != nil {
				return nil, err
			}
			if open {
				ok = it.Seek(chunkKey(id+1, 0)) // skip all of it
				continue
			}
			checked = id
		}
		keys = append(keys, slices.Clone(it.Key()))
		ok = it.Next()
	}
	return keys, it.Error()
}

// IsPending reports whether the chunk still waits: it does not once a final
// state was reported for it.
func (s *Store) IsPending(p PendingChunk) (bool, error) {
	has, err := s.db.Has(p.key, nil)
	if err != nil {
		return false, fmt.Errorf("look up chunk %s: %w", p.Chunk.Address(), err)
	}
	return has, nil
}

// Report records what became of a pending chunk: it updates the counts of
// its tag, if the tag still exists, and drops the chunk unless it was only
// sent. Reporting a dropped chunk again does nothing.
func (s *Store) Report(p PendingChunk, state storage.ChunkState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch has, err := s.db.Has(p.key, nil); {
	case err != nil:
		return fmt.Errorf("report chunk %s: %w", p.Chunk.Address(), err)
	case !has:
		return nil
	}

	b := new(leveldb.Batch)
	if state != storage.ChunkSent {
		if err := dropChunk(b, p.key, p.Chunk); err != nil {
			return fmt.Errorf("report chunk %s: %w", p.Chunk.Address(), err)
		}
	}
	switch tag, err := s.Session(p.TagID); {
	case errors.Is(err, storage.ErrNotFound): // deleted
	case err != nil:
		return fmt.Errorf("report chunk %s: %w", p.Chunk.Address(), err)
	default:
		switch state {
		case storage.ChunkSent:
			tag.Sent++
		case storage.ChunkStored:
			tag.Stored++
			tag.Synced++
		case storage.ChunkSynced:
			tag.Synced++
		case storage.ChunkCouldNotSync:
			// Not counted, as in bee: it shows as split minus synced.
		}
		b.Put(tagKey(tag.TagID), encodeTag(tag))
	}
	if err := s.db.Write(b, nil); err != nil {
		return fmt.Errorf("report chunk %s: %w", p.Chunk.Address(), err)
	}
	return nil
}

// session is one upload. Its fields are guarded by the store's mutex.
type session struct {
	store       *Store
	id          uint64
	tagID       uint64
	chunks      uint64 // chunks stored in it
	split, seen uint64 // counts to add to the tag
	done        bool
	dropped     bool
}

// Put stores the chunk, which must be stamped. A chunk that already waits to
// be pushed with the same batch is only counted as seen, whatever its data:
// as in bee, the first of two single owner chunks at an address stays.
func (u *session) Put(ctx context.Context, ch swarm.Chunk) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ch.Stamp() == nil {
		return errNoStamp
	}

	s := u.store
	s.mu.Lock()
	defer s.mu.Unlock()

	if u.done || u.dropped {
		return ErrSessionEnded
	}
	seen, err := u.has(ch)
	if err != nil {
		return fmt.Errorf("put chunk %s: %w", ch.Address(), err)
	}
	if seen {
		u.split++
		u.seen++
		return nil
	}

	value, err := encodeChunk(ch, u.tagID)
	if err != nil {
		return fmt.Errorf("put chunk %s: %w", ch.Address(), err)
	}
	b := new(leveldb.Batch)
	b.Put(chunkKey(u.id, u.chunks), value)
	b.Put(addrKey(ch, u.id), be(u.chunks))
	if err := s.db.Write(b, nil); err != nil {
		return fmt.Errorf("put chunk %s: %w", ch.Address(), err)
	}
	u.chunks++
	u.split++
	return nil
}

// has reports whether the chunk is stored with its batch in this session or
// in one that is done. One in another open session does not count, since
// that session may still be dropped.
func (u *session) has(ch swarm.Chunk) (bool, error) {
	prefix := addrPrefix(ch)
	it := u.store.db.NewIterator(util.BytesPrefix(prefix), nil)
	defer it.Release()
	for it.Next() {
		if len(it.Key()) != len(prefix)+8 {
			return false, errInvalidEntry
		}
		id := binary.BigEndian.Uint64(it.Key()[len(prefix):])
		if id == u.id {
			return true, nil
		}
		open, err := u.store.db.Has(openKey(id), nil)
		if err != nil {
			return false, err
		}
		if !open {
			return true, nil
		}
	}
	return false, it.Error()
}

// Done ends the upload: its chunks are now pending, and the tag gets its
// counts and, unless it is zero, the address. It does nothing if the upload
// is already done.
func (u *session) Done(addr swarm.Address) error {
	s := u.store
	s.mu.Lock()
	defer s.mu.Unlock()

	if u.done {
		return nil
	}
	if u.dropped {
		return ErrSessionEnded
	}

	b := new(leveldb.Batch)
	b.Delete(openKey(u.id))
	switch tag, err := s.Session(u.tagID); {
	case errors.Is(err, storage.ErrNotFound): // deleted during the upload
	case err != nil:
		return fmt.Errorf("end upload: %w", err)
	default:
		tag.Split += u.split
		tag.Seen += u.seen
		if !addr.IsZero() {
			tag.Address = addr
		}
		b.Put(tagKey(tag.TagID), encodeTag(tag))
	}
	if err := s.db.Write(b, &opt.WriteOptions{Sync: true}); err != nil {
		return fmt.Errorf("end upload: %w", err)
	}
	u.done = true
	select {
	case s.ready <- struct{}{}:
	default: // already signaled
	}
	return nil
}

// Cleanup drops the upload and its chunks. It does nothing if the upload has
// ended.
func (u *session) Cleanup() error {
	s := u.store
	s.mu.Lock()
	defer s.mu.Unlock()

	if u.done {
		return nil
	}
	u.dropped = true // no more puts, even if dropping it fails halfway
	if err := s.dropSession(u.id); err != nil {
		return fmt.Errorf("drop upload: %w", err)
	}
	return nil
}

// dropSession drops the chunks of an open session, then its open mark: if it
// is interrupted, the session is still open and dropped at the next Open.
func (s *Store) dropSession(id uint64) error {
	it := s.db.NewIterator(&util.Range{Start: chunkKey(id, 0), Limit: chunkKey(id+1, 0)}, nil)
	defer it.Release()

	b := new(leveldb.Batch)
	for it.Next() {
		ch, _, err := decodeChunk(it.Value())
		if err != nil {
			return err
		}
		if err := dropChunk(b, it.Key(), ch); err != nil {
			return err
		}
		if b.Len() >= 2*cleanupBatch {
			if err := s.db.Write(b, nil); err != nil {
				return err
			}
			b.Reset()
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	b.Delete(openKey(id))
	return s.db.Write(b, nil)
}

// dropChunk adds to b the deletes of the chunk stored at key.
func dropChunk(b *leveldb.Batch, key []byte, ch swarm.Chunk) error {
	id, _, err := parseChunkKey(key)
	if err != nil {
		return err
	}
	b.Delete(key)
	b.Delete(addrKey(ch, id))
	return nil
}

// counter returns the number at key, 0 if there is none.
func (s *Store) counter(key string) (uint64, error) {
	v, err := s.db.Get([]byte(key), nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, errInvalidEntry
	}
	return binary.BigEndian.Uint64(v), nil
}

func notFound(err error) error {
	if errors.Is(err, leveldb.ErrNotFound) {
		return storage.ErrNotFound
	}
	return err
}

func be(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }

func tagKey(id uint64) []byte { return strconv.AppendUint([]byte(prefixTag), id, 10) }

func openKey(session uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(prefixOpen), session)
}

func chunkKey(session, n uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64([]byte(prefixChunk), session), n)
}

func parseChunkKey(key []byte) (session, n uint64, err error) {
	if len(key) != len(prefixChunk)+16 {
		return 0, 0, errInvalidEntry
	}
	key = key[len(prefixChunk):]
	return binary.BigEndian.Uint64(key), binary.BigEndian.Uint64(key[8:]), nil
}

func addrPrefix(ch swarm.Chunk) []byte {
	k := append([]byte(prefixAddr), ch.Address().Bytes()...)
	return append(k, ch.Stamp().BatchID()...)
}

func addrKey(ch swarm.Chunk, session uint64) []byte {
	return binary.BigEndian.AppendUint64(addrPrefix(ch), session)
}

func encodeTag(t storer.SessionInfo) []byte {
	v := make([]byte, 0, tagSize)
	for _, n := range []uint64{t.TagID, t.Split, t.Seen, t.Stored, t.Sent, t.Synced, uint64(t.StartedAt)} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	// Of an encrypted reference, only the address is kept, not the key; no
	// address is all zeros.
	v = v[:tagSize]
	copy(v[7*8:], t.Address.Bytes())
	return v
}

func decodeTag(v []byte) (storer.SessionInfo, error) {
	if len(v) != tagSize {
		return storer.SessionInfo{}, errInvalidEntry
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(v[8*i:]) }
	addr := swarm.NewAddress(slices.Clone(v[7*8:]))
	if addr.Equal(swarm.EmptyAddress) {
		addr = swarm.ZeroAddress
	}
	return storer.SessionInfo{
		TagID:     n(0),
		Split:     n(1),
		Seen:      n(2),
		Stored:    n(3),
		Sent:      n(4),
		Synced:    n(5),
		StartedAt: int64(n(6)),
		Address:   addr,
	}, nil
}

func encodeChunk(ch swarm.Chunk, tagID uint64) ([]byte, error) {
	stamp, err := ch.Stamp().MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("marshal stamp: %w", err)
	}
	if len(ch.Address().Bytes()) != swarm.HashSize || len(stamp) != postage.StampSize {
		return nil, errInvalidEntry
	}
	v := make([]byte, 0, chunkHeaderSize+len(ch.Data()))
	v = binary.BigEndian.AppendUint64(v, tagID)
	v = append(v, ch.Address().Bytes()...)
	v = append(v, stamp...)
	return append(v, ch.Data()...), nil
}

// decodeChunk copies what it keeps of v.
func decodeChunk(v []byte) (ch swarm.Chunk, tagID uint64, err error) {
	if len(v) < chunkHeaderSize {
		return nil, 0, errInvalidEntry
	}
	v = slices.Clone(v)
	tagID = binary.BigEndian.Uint64(v)
	addr, stampBytes, data := v[8:8+swarm.HashSize:8+swarm.HashSize], v[8+swarm.HashSize:chunkHeaderSize], v[chunkHeaderSize:]
	stamp := new(postage.Stamp)
	if err := stamp.UnmarshalBinary(stampBytes); err != nil {
		return nil, 0, fmt.Errorf("unmarshal stamp: %w", err)
	}
	return swarm.NewChunk(swarm.NewAddress(addr), data).WithStamp(stamp).WithTagID(uint32(tagID)), tagID, nil
}
