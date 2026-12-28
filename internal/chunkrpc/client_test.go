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
	"strings"
	"testing"
	"time"

	beeChunkRPC "github.com/ethersphere/bee/v2/pkg/chunkrpc"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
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
	putErr  error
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
	return n.receipt, n.putErr
}

// pair serves chunks with bee's chunk RPC server on a socket and returns a
// client of it and the function that stops the server.
func pair(t *testing.T, chunks node.Chunks) (*chunkrpc.Client, func()) {
	t.Helper()
	client, _, stop := pairOn(t, chunks)
	return client, stop
}

// pairOn is pair, and returns the socket too.
func pairOn(t *testing.T, chunks node.Chunks) (client *chunkrpc.Client, socket string, stop func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "crpc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket = filepath.Join(dir, "chunk.sock")
	stop, err = beeChunkRPC.Serve(chunks, socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	client, err = chunkrpc.Dial(socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, socket, stop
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

// TestErrorsKeepTheirCause checks that a node error arrives with its code and
// message, and is the same bee errors on both sides of the socket, as the
// handlers check for them, and no other.
func TestErrorsKeepTheirCause(t *testing.T) {
	t.Parallel()

	known := []error{
		node.ErrChunkInvalidAddress, node.ErrChunkInvalidData, node.ErrPostageNotSynced,
		postage.ErrStampInvalid, postage.ErrOwnerMismatch, postage.ErrBucketMismatch, postage.ErrInvalidIndex,
		postage.ErrNotUsable, postage.ErrChainDisabled, storage.ErrNotFound, topology.ErrNotFound, pusher.ErrCouldNotSync,
	}
	tests := []struct {
		name string
		code node.ChunkErrorCode
		err  error
	}{
		{"missing chunk", node.ChunkErrorNotFound, storage.ErrNotFound},
		{"no peer", node.ChunkErrorUnavailable, topology.ErrNotFound},
		{"could not sync", node.ChunkErrorUnavailable, pusher.ErrCouldNotSync},
		{"unknown batch while syncing", node.ChunkErrorUnavailable, fmt.Errorf("%w: %w", node.ErrPostageNotSynced, storage.ErrNotFound)},
		{"new batch while syncing", node.ChunkErrorUnavailable, fmt.Errorf("%w: %w", node.ErrPostageNotSynced, postage.ErrNotUsable)},
		{"address", node.ChunkErrorInvalid, node.ErrChunkInvalidAddress},
		{"data", node.ChunkErrorInvalid, node.ErrChunkInvalidData},
		{"stamp", node.ChunkErrorInvalid, postage.ErrStampInvalid},
		{"owner", node.ChunkErrorInvalid, postage.ErrOwnerMismatch},
		{"bucket", node.ChunkErrorInvalid, postage.ErrBucketMismatch},
		{"index", node.ChunkErrorInvalid, postage.ErrInvalidIndex},
		{"unknown batch", node.ChunkErrorInvalid, storage.ErrNotFound},
		{"unusable batch", node.ChunkErrorInvalid, postage.ErrNotUsable},
		{"no chain", node.ChunkErrorInvalid, postage.ErrChainDisabled},
		{"no reason", node.ChunkErrorInvalid, errors.New("a stamp of no kind")},
		{"internal", node.ChunkErrorInternal, errors.New("disk on fire")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			addr := swarm.RandAddress(t)
			sent := &node.ChunkError{Address: addr, Code: tc.code, Err: fmt.Errorf("node: %w", tc.err)}
			client, _ := pair(t, &nodeChunks{getErr: sent, putErr: sent})

			_, getErr := client.Get(t.Context(), addr)
			_, putErr := client.Put(t.Context(), addr, []byte{1}, []byte{2})
			for op, err := range map[string]error{"Get": getErr, "Put": putErr} {
				chErr := chunkError(t, err)
				if chErr.Code != tc.code || !chErr.Address.Equal(addr) || !strings.Contains(err.Error(), tc.err.Error()) {
					t.Errorf("%s: got %v, want code %v for %s with the node's message", op, err, tc.code, addr)
				}
				for _, k := range known {
					if got, want := errors.Is(err, k), errors.Is(sent, k); got != want {
						t.Errorf("%s: is %q: %v, want %v as in the node", op, k, got, want)
					}
				}
			}
		})
	}
}

// TestReconnectsSoon checks that the client reaches a node that is back after
// an outage within the longest delay between two tries, however long the
// outage was.
func TestReconnectsSoon(t *testing.T) {
	t.Parallel()

	addr := swarm.RandAddress(t)
	chunks := &nodeChunks{chunk: swarm.NewChunk(addr, []byte{1})}
	client, socket, stop := pairOn(t, chunks)
	stop()

	// Long enough for gRPC's default delays to pass five seconds.
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if _, err := client.Get(t.Context(), addr); err == nil {
			t.Fatal("got a chunk from a stopped node")
		}
	}
	stop, err := beeChunkRPC.Serve(chunks, socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)

	const limit = 3 * time.Second
	back := time.Now()
	for {
		_, err := client.Get(t.Context(), addr)
		if err == nil {
			return
		}
		if time.Since(back) > limit {
			t.Fatalf("not connected %s after the node was back: %v", limit, err)
		}
		time.Sleep(20 * time.Millisecond)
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
