// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package chunkrpc_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	beeChunkRPC "github.com/ethersphere/bee/v2/pkg/chunkrpc"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/internal/chunkrpc"
)

// nodeChunks is a node chunk service with canned answers, and what Put got.
type nodeChunks struct {
	chunk   swarm.Chunk
	getErr  error
	receipt *node.UploadReceipt
	put     struct {
		addr        swarm.Address
		data, stamp []byte
	}
}

func (n *nodeChunks) Get(context.Context, swarm.Address) (swarm.Chunk, error) {
	return n.chunk, n.getErr
}

func (n *nodeChunks) Put(_ context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	n.put.addr, n.put.data, n.put.stamp = addr, data, stamp
	return n.receipt, nil
}

// pair serves chunks with bee's chunk RPC server on a socket and returns a
// client of it and the function that stops the server.
func pair(t *testing.T, chunks node.Chunks) (*chunkrpc.Client, func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "crpc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "chunk.sock")
	stop, err := beeChunkRPC.Serve(chunks, socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	client, err := chunkrpc.Dial(socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, stop
}

func chunkError(t *testing.T, err error) *node.ChunkError {
	t.Helper()
	var chErr *node.ChunkError
	if !errors.As(err, &chErr) {
		t.Fatalf("got %v, want a *node.ChunkError", err)
	}
	return chErr
}

// TestGetRoundTrip checks that a chunk the node has comes back through the
// socket with its data.
func TestGetRoundTrip(t *testing.T) {
	t.Parallel()

	addr := swarm.RandAddress(t)
	data := []byte{8, 0, 0, 0, 0, 0, 0, 0, 'b', 'e', 'e'}
	client, _ := pair(t, &nodeChunks{chunk: swarm.NewChunk(addr, data)})

	got, err := client.Get(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(addr) || !bytes.Equal(got.Data(), data) {
		t.Fatalf("got %s %x, want %s %x", got.Address(), got.Data(), addr, data)
	}
}

// TestGetErrorIsTheBeeError checks that a failed Get reaches the caller as
// the bee error the node failed with, so the handlers answer as they do for
// an in-process call: not found, or no usable peer.
func TestGetErrorIsTheBeeError(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		code node.ChunkErrorCode
		bee  error
	}{
		{"not found", node.ChunkErrorNotFound, storage.ErrNotFound},
		{"no usable peer", node.ChunkErrorUnavailable, topology.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := swarm.RandAddress(t)
			cause := fmt.Errorf("retrieve: %w", tc.bee)
			client, _ := pair(t, &nodeChunks{getErr: &node.ChunkError{Address: addr, Code: tc.code, Err: cause}})

			_, err := client.Get(t.Context(), addr)
			chErr := chunkError(t, err)
			if chErr.Code != tc.code || !chErr.Address.Equal(addr) {
				t.Fatalf("got %v, want code %v for %s", err, tc.code, addr)
			}
			if !errors.Is(err, tc.bee) {
				t.Fatalf("got %v, which is not %v", err, tc.bee)
			}
		})
	}
}

// TestGetOtherErrorKeepsTheCodeOnly checks that a Get failure the node
// reports as INTERNAL arrives with its code and message, and matches no bee
// error: the handlers answer it as an internal error either way.
func TestGetOtherErrorKeepsTheCodeOnly(t *testing.T) {
	t.Parallel()

	addr := swarm.RandAddress(t)
	client, _ := pair(t, &nodeChunks{getErr: &node.ChunkError{Address: addr, Code: node.ChunkErrorInternal, Err: storage.ErrNotFound}})

	_, err := client.Get(t.Context(), addr)
	if chErr := chunkError(t, err); chErr.Code != node.ChunkErrorInternal {
		t.Fatalf("got %v, want INTERNAL", err)
	}
	if errors.Is(err, storage.ErrNotFound) {
		t.Fatal("an INTERNAL failure matched storage.ErrNotFound")
	}
}

// TestPutRoundTrip checks that Put hands the node the address, data and
// stamp, and returns every field of its receipt.
func TestPutRoundTrip(t *testing.T) {
	t.Parallel()

	receipt := &node.UploadReceipt{
		Address:       swarm.RandAddress(t),
		Storer:        swarm.RandAddress(t),
		Signature:     bytes.Repeat([]byte{1}, 65),
		Nonce:         bytes.Repeat([]byte{2}, 32),
		StorageRadius: 9,
	}
	chunks := &nodeChunks{receipt: receipt}
	client, _ := pair(t, chunks)

	data, stamp := []byte{3, 4}, bytes.Repeat([]byte{5}, 113)
	got, err := client.Put(t.Context(), receipt.Address, data, stamp)
	if err != nil {
		t.Fatal(err)
	}
	if !chunks.put.addr.Equal(receipt.Address) || !bytes.Equal(chunks.put.data, data) || !bytes.Equal(chunks.put.stamp, stamp) {
		t.Fatalf("the node got %s %x %x, want %s %x %x", chunks.put.addr, chunks.put.data, chunks.put.stamp, receipt.Address, data, stamp)
	}
	if !got.Address.Equal(receipt.Address) || !got.Storer.Equal(receipt.Storer) ||
		!bytes.Equal(got.Signature, receipt.Signature) || !bytes.Equal(got.Nonce, receipt.Nonce) ||
		got.StorageRadius != receipt.StorageRadius {
		t.Fatalf("got %+v, want %+v", got, receipt)
	}
}

// TestStoppedNodeIsNotAChunkError checks that a call the node does not
// answer, because it stopped, fails with an error that is no answer of the
// node.
func TestStoppedNodeIsNotAChunkError(t *testing.T) {
	t.Parallel()

	client, stop := pair(t, &nodeChunks{})
	stop()

	_, err := client.Get(t.Context(), swarm.RandAddress(t))
	if err == nil {
		t.Fatal("got a chunk from a stopped node")
	}
	var chErr *node.ChunkError
	if errors.As(err, &chErr) {
		t.Fatalf("got the node error %v, want a transport error", err)
	}
}

// TestCancelIsTheContextError checks that a caller that gives up gets its
// context's error, as an in-process call would.
func TestCancelIsTheContextError(t *testing.T) {
	t.Parallel()

	client, _ := pair(t, &nodeChunks{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := client.Get(ctx, swarm.RandAddress(t)); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}
