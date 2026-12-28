// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	beeChunkRPC "github.com/ethersphere/bee/v2/pkg/chunkrpc"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/chunkrpc"
)

// chunkSocketName is the socket in the envelope's own temporary directory.
const chunkSocketName = "chunk.sock"

// chunkRPC is the node's chunk service as the envelope reaches it: Get over
// the chunk RPC, Put still in-process. A Put fails for many bee errors
// under one SWIP code, and the handlers tell them apart to answer as bee
// does; until the SWIP names them, a Put keeps the node's own errors.
type chunkRPC struct {
	get node.Chunks // the client of the socket
	put node.Chunks // the node itself
}

func (c chunkRPC) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	return c.get.Get(ctx, addr)
}

func (c chunkRPC) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	return c.put.Put(ctx, addr, data, stamp)
}

// serveChunks has the node serve its chunks on a unix socket in a directory
// of the envelope's own, and returns the chunk service that reads over it.
// The directory is temporary and private to the user: nothing outside the
// process looks the socket up.
func (s *Server) serveChunks(chunks node.Chunks) (node.Chunks, error) {
	dir, err := os.MkdirTemp("", "envelope-chunk-")
	if err != nil {
		return nil, fmt.Errorf("chunk socket: %w", err)
	}
	socket := filepath.Join(dir, chunkSocketName)
	stop, err := beeChunkRPC.Serve(chunks, socket)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	client, err := chunkrpc.Dial(socket)
	if err != nil {
		stop()
		_ = os.RemoveAll(dir)
		return nil, err
	}
	s.mu.Lock()
	s.chunkClient, s.stopChunkRPC, s.chunkDir = client, stop, dir
	s.mu.Unlock()
	return chunkRPC{get: client, put: chunks}, nil
}

// closeChunks closes the client, stops the node's chunk RPC and removes its
// directory. It does nothing when the chunk RPC was not started, or was
// closed already.
func (s *Server) closeChunks() {
	s.mu.Lock()
	client, stop, dir := s.chunkClient, s.stopChunkRPC, s.chunkDir
	s.chunkClient, s.stopChunkRPC, s.chunkDir = nil, nil, ""
	s.mu.Unlock()
	if client != nil {
		_ = client.Close()
	}
	if stop != nil {
		stop()
	}
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}
