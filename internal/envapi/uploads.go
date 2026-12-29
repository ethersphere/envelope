// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploadqueue"
	"github.com/ethersphere/envelope/internal/uploads"
	"github.com/ethersphere/envelope/internal/uploadstore"
	"github.com/spf13/viper"
)

const (
	// optionEnvelopeUploadStore makes the envelope keep new deferred uploads
	// in its own store.
	optionEnvelopeUploadStore = "envelope-upload-store"

	// optionDataDir is bee's data directory; empty keeps everything in
	// memory.
	optionDataDir = "data-dir"

	// uploadStoreDir is the envelope's upload store in the data directory.
	uploadStoreDir = "envelope-uploads"
)

// ownUploads is the envelope's own upload store and the queue that hands its
// chunks to the node.
type ownUploads struct {
	store *uploadstore.Store
	queue *uploadqueue.Queue
}

// openOwnUploads opens the envelope's upload store and starts its queue. It
// returns nil if there is none to open: the option is off and it was never
// on with this data directory. A store left from when it was on is still
// opened, so its chunks are sent and its tags stay usable; if that fails, the
// node runs without it, as the option asks. chunks is the node's service
// without the wait for peers.
func openOwnUploads(b *node.Bee, chunks node.Chunks, cfg *viper.Viper, logger log.Logger) (*ownUploads, error) {
	enabled := cfg.GetBool(optionEnvelopeUploadStore)
	path := cfg.GetString(optionDataDir)
	if path != "" {
		path = filepath.Join(path, uploadStoreDir)
	}
	if !enabled {
		if path == "" {
			return nil, nil
		}
		if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
	}
	store, err := uploadstore.Open(path, uploads.FirstTag)
	if err != nil {
		if enabled {
			return nil, fmt.Errorf("envelope api: %w", err)
		}
		logger.Error(err, "the envelope's upload store can't be opened: deferred uploads waiting in it are not sent", "path", path)
		return nil, nil
	}
	return &ownUploads{
		store: store,
		queue: uploadqueue.New(uploadqueue.Options{
			Store:      store,
			Chunks:     chunks,
			Overlay:    b.Overlay,
			Stabilized: b.Stabilized,
			Logger:     logger,
		}),
	}, nil
}

// close stops the queue, then closes the store. The chunks still waiting are
// sent after the next start. A nil ownUploads has nothing to close.
func (u *ownUploads) close() error {
	if u == nil {
		return nil
	}
	return errors.Join(u.queue.Close(), u.store.Close())
}

// waitingFirst is the node's chunk service with a Get that first looks in
// the envelope's upload store: a chunk that waits there is not in the node,
// and may not be on the network yet.
type waitingFirst struct {
	node.Chunks
	store  *uploadstore.Store
	logger log.Logger
}

func (c waitingFirst) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	ch, err := c.store.Get(ctx, addr)
	if err == nil {
		return ch, nil
	}
	if !errors.Is(err, storage.ErrNotFound) {
		c.logger.Error(err, "reading the envelope's upload store failed, asking the node", "chunk_address", addr)
	}
	return c.Chunks.Get(ctx, addr)
}

// headWaiting reports whether a request is a HEAD /chunks/{address} for a
// chunk that waits in the envelope's upload store, which bee, asked for its
// own chunks only, would not find. Bee gets every other HEAD, and those with
// ACT headers, which name another address.
func (api *Api) headWaiting(r *http.Request) bool {
	if api.ownStore == nil || r.Method != http.MethodHead {
		return false
	}
	for _, h := range proxiedChunkHeaders {
		if _, ok := r.Header[h]; ok && h != SwarmCacheHeader {
			return false
		}
	}
	addr, err := swarm.ParseHexAddress(r.PathValue("address"))
	if err != nil {
		return false
	}
	_, err = api.ownStore.Get(r.Context(), addr)
	return err == nil
}
