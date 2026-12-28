// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package chunkrpc calls the embedded bee node's chunk service (node.Chunks)
// over the SWIP-89 Chunk RPC, on a unix socket.
package chunkrpc

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ethersphere/bee/v2/pkg/chunkrpc/chunkv1"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client is a node's chunk service, reached over the chunk RPC. What the
// node answers crosses as the SWIP carries it, a code and a message.
type Client struct {
	conn *grpc.ClientConn
	rpc  chunkv1.ChunkServiceClient
}

// Dial prepares a client of the node on the unix socket. It does not
// connect: calls fail until the node serves the socket, and connect again
// on their own once it does.
func Dial(socket string) (*Client, error) {
	path, err := filepath.Abs(socket)
	if err != nil {
		return nil, fmt.Errorf("chunk socket: %w", err)
	}
	conn, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("chunk socket: %w", err)
	}
	return &Client{conn: conn, rpc: chunkv1.NewChunkServiceClient(conn)}, nil
}

// Close closes the connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Get returns the chunk at addr, or a *node.ChunkError with the node's code.
// A Get fails for one of two bee errors only, each with a code of its own,
// so the client puts that error back and the handlers match it as they do
// in-process.
func (c *Client) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	resp, err := c.rpc.Get(ctx, &chunkv1.GetRequest{Address: addr.Bytes()})
	if err != nil {
		return nil, transportError(ctx, err)
	}
	switch r := resp.GetResult().(type) {
	case *chunkv1.GetResponse_Chunk:
		return swarm.NewChunk(addr, r.Chunk.GetData()), nil
	case *chunkv1.GetResponse_Error:
		return nil, getError(addr, r.Error)
	default:
		return nil, internal(addr, "get: reply with neither a chunk nor an error")
	}
}

// Put pushes the stamped chunk at addr and returns the node's receipt, or a
// *node.ChunkError with the node's code. Unlike a Get, a Put fails for many
// bee errors under one code, so the client cannot put them back: the
// envelope still puts chunks in-process.
func (c *Client) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	resp, err := c.rpc.Put(ctx, &chunkv1.PutRequest{Address: addr.Bytes(), Data: data, Stamp: stamp})
	if err != nil {
		return nil, transportError(ctx, err)
	}
	switch r := resp.GetResult().(type) {
	case *chunkv1.PutResponse_Receipt:
		rc := r.Receipt
		return &node.UploadReceipt{
			Address:       swarm.NewAddress(rc.GetAddress()),
			Storer:        swarm.NewAddress(rc.GetStorer()),
			Signature:     rc.GetSignature(),
			Nonce:         rc.GetNonce(),
			StorageRadius: uint8(rc.GetStorageRadius()),
		}, nil
	case *chunkv1.PutResponse_Error:
		return nil, chunkError(addr, r.Error)
	default:
		return nil, internal(addr, "put: reply with neither a receipt nor an error")
	}
}

// getError is a failed Get as the handlers see it in-process. The node's
// Get fails with storage.ErrNotFound when no peer had the chunk, and with
// topology.ErrNotFound when no peer was usable (bee's retrieveErrorCode);
// any other failure is INTERNAL.
func getError(addr swarm.Address, e *chunkv1.ChunkError) error {
	err := chunkError(addr, e)
	switch err.Code {
	case node.ChunkErrorNotFound:
		err.Err = fmt.Errorf("%w: %w", storage.ErrNotFound, err.Err)
	case node.ChunkErrorUnavailable:
		err.Err = fmt.Errorf("%w: %w", topology.ErrNotFound, err.Err)
	}
	return err
}

// chunkError is the node's error with the code and the message the node
// sent. A code the SWIP does not define is INTERNAL.
func chunkError(addr swarm.Address, e *chunkv1.ChunkError) *node.ChunkError {
	code := node.ChunkErrorCode(e.GetCode())
	if code < node.ChunkErrorNotFound || code > node.ChunkErrorInternal {
		code = node.ChunkErrorInternal
	}
	return &node.ChunkError{Address: addr, Code: code, Err: errors.New(e.GetMessage())}
}

func internal(addr swarm.Address, msg string) *node.ChunkError {
	return &node.ChunkError{Address: addr, Code: node.ChunkErrorInternal, Err: errors.New(msg)}
}

// transportError is a failed call that got no reply from the node: the
// caller's own cancel or deadline as its context error, anything else as the
// gRPC error. It is never a *node.ChunkError: the SWIP keeps a binding
// failure apart from the node's answers.
func transportError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}
