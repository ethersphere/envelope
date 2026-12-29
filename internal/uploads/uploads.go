// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package uploads joins the envelope's own upload store and the node's into
// one node.Uploads, so that the API can serve both: new uploads go to the
// envelope's store, and the tags of earlier ones, in the node's store, stay
// usable. A tag's ID tells which store has it.
//
// Pins stay in the node: a pinned upload puts its chunks in the envelope's
// store, to be pushed, and in a pin collection of the node.
package uploads

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FirstTag is the lowest ID of a tag in the envelope's store, which must be
// opened with it. The node counts its tags from 1 and does not get here. IDs
// must fit in 32 bits, as those of a chunk's tag do.
const FirstTag = 1_000_000_001

// maxListSessions caps a page of ListSessions, as the stores do.
const maxListSessions = 1000

var _ node.Uploads = (*Uploads)(nil)

// Uploads is the two stores as one.
type Uploads struct{ o Options }

// Options are what Uploads needs.
type Options struct {
	Own  node.Uploads // the envelope's store, opened with FirstTag
	Node node.Uploads // the node's store
	Pins node.Pinning // the node's pin store
	// NewTagsInNode makes new tags, and so new uploads, go to the node's
	// store: the envelope's is only to be emptied.
	NewTagsInNode bool
}

// New returns the uploads in both stores.
func New(o Options) *Uploads { return &Uploads{o: o} }

// store returns the store that has the tag, if there is such a tag.
func (u *Uploads) store(tagID uint64) node.Uploads {
	if tagID >= FirstTag {
		return u.o.Own
	}
	return u.o.Node
}

// NewSession creates a tag in the store that takes new uploads.
func (u *Uploads) NewSession() (storer.SessionInfo, error) {
	if u.o.NewTagsInNode {
		return u.o.Node.NewSession()
	}
	return u.o.Own.NewSession()
}

// Session returns the tag with the ID, or storage.ErrNotFound.
func (u *Uploads) Session(tagID uint64) (storer.SessionInfo, error) {
	return u.store(tagID).Session(tagID)
}

// DeleteSession deletes the tag with the ID.
func (u *Uploads) DeleteSession(tagID uint64) error { return u.store(tagID).DeleteSession(tagID) }

// Upload starts an upload in the store that has the tag, pinning the chunks
// in the node if pin is set.
func (u *Uploads) Upload(ctx context.Context, pin bool, tagID uint64) (storer.PutterSession, error) {
	if !pin || tagID < FirstTag {
		return u.store(tagID).Upload(ctx, pin, tagID)
	}
	upload, err := u.o.Own.Upload(ctx, false, tagID)
	if err != nil {
		return nil, err
	}
	collection, err := u.o.Pins.NewCollection(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("new pin collection: %w", err), upload.Cleanup())
	}
	return &pinnedSession{upload: upload, collection: collection, pins: u.o.Pins}, nil
}

// ListSessions returns up to limit tags of both stores, 1000 at most, after
// the tag ID after, skipping offset of them, in bee's order: that of the
// decimal IDs as text.
func (u *Uploads) ListSessions(ctx context.Context, after uint64, offset, limit int) ([]storer.SessionInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("list tags: %w", err)
	}
	limit = min(limit, maxListSessions)
	if limit <= 0 {
		return nil, nil
	}
	offset = max(offset, 0)
	// No more than the request needs, if one page has it all.
	page := min(min(offset, maxListSessions)+limit, maxListSessions)
	own := &tagReader{store: u.o.Own, after: after, page: page}
	ofNode := &tagReader{store: u.o.Node, after: after, page: page}

	var tags []storer.SessionInfo
	for len(tags) < limit {
		a, err := own.peek(ctx)
		if err != nil {
			return nil, err
		}
		b, err := ofNode.peek(ctx)
		if err != nil {
			return nil, err
		}
		next := own
		switch {
		case a == nil && b == nil:
			return tags, nil
		case a == nil, b != nil && textLess(b.TagID, a.TagID):
			next = ofNode
		}
		tag := next.pop()
		if offset > 0 {
			offset--
			continue
		}
		tags = append(tags, tag)
	}
	return tags, nil
}

func textLess(a, b uint64) bool {
	return strconv.FormatUint(a, 10) < strconv.FormatUint(b, 10)
}

// tagReader reads the tags of one store in order, a page at a time.
type tagReader struct {
	store node.Uploads
	after uint64 // the last tag read
	page  int
	tags  []storer.SessionInfo // read and not popped yet
	end   bool                 // no more to read
}

// peek returns the next tag, nil if there is none.
func (r *tagReader) peek(ctx context.Context) (*storer.SessionInfo, error) {
	if len(r.tags) == 0 && !r.end {
		tags, err := r.store.ListSessions(ctx, r.after, 0, r.page)
		if err != nil {
			return nil, err
		}
		r.tags, r.end = tags, len(tags) < r.page
		if len(tags) > 0 {
			r.after = tags[len(tags)-1].TagID
		}
	}
	if len(r.tags) == 0 {
		return nil, nil
	}
	return &r.tags[0], nil
}

// pop returns the tag that peek returned and moves past it.
func (r *tagReader) pop() storer.SessionInfo {
	tag := r.tags[0]
	r.tags = r.tags[1:]
	return tag
}

// pinnedSession is an upload to the envelope's store whose chunks are also
// pinned in the node. As in bee, the two parts end one after the other, the
// upload first: if the node stops in between, the content is pushed but not
// pinned, and the node drops the unfinished collection when it starts.
type pinnedSession struct {
	upload     storer.PutterSession
	collection storer.PutterSession
	pins       node.Pinning
}

func (s *pinnedSession) Put(ctx context.Context, ch swarm.Chunk) error {
	if err := s.upload.Put(ctx, ch); err != nil {
		return err
	}
	if err := s.collection.Put(ctx, ch); err != nil {
		return fmt.Errorf("pin chunk %s: %w", ch.Address(), err)
	}
	return nil
}

// Done ends the upload and pins root. It may be called again to pin the same
// chunks under another root, as for bee's session; the upload keeps the
// first one.
func (s *pinnedSession) Done(root swarm.Address) error {
	if err := s.upload.Done(root); err != nil {
		return err
	}
	err := s.collection.Done(root)
	if err == nil {
		return nil
	}
	// Errors leave root out: an encrypted reference holds its key.
	//
	// The node refuses a root that is pinned already, with an error of its
	// own that can't be told from others. The upload went through then, and
	// the new collection is not needed.
	if has, hasErr := s.pins.HasPin(root); hasErr != nil || !has {
		return errors.Join(fmt.Errorf("end pin collection: %w", err), hasErr)
	}
	if err := s.collection.Cleanup(); err != nil {
		return fmt.Errorf("drop second pin collection: %w", err)
	}
	return nil
}

// Cleanup drops what has not ended of the upload and the pin.
func (s *pinnedSession) Cleanup() error {
	return errors.Join(s.upload.Cleanup(), s.collection.Cleanup())
}
