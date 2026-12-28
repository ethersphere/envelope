// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package chunkrpc calls a bee node's chunk service (node.Chunks) over the
// SWIP-89 Chunk RPC, on a unix socket, when the node runs as a separate
// process.
package chunkrpc

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/ethersphere/bee/v2/pkg/chunkrpc/chunkv1"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

// Client is a node's chunk service, reached over the chunk RPC. What the
// node answers crosses as the SWIP carries it, a code, a reason and a
// message: the client turns the code and reason back into the bee errors
// they stand for, so its callers handle the node's errors as they do when
// the node runs in their own process.
type Client struct {
	conn *grpc.ClientConn
	rpc  chunkv1.ChunkServiceClient
}

// The delays between two tries to connect. gRPC's own grow to two minutes,
// which suits a remote server under load; on a local socket a try costs next
// to nothing, and the node should be in use soon after it is back.
const (
	minReconnectDelay = 100 * time.Millisecond
	maxReconnectDelay = time.Second
	// connectTimeout is how long one try may take, gRPC's own default.
	connectTimeout = 20 * time.Second
)

// Dial prepares a client of the node on the unix socket. It does not
// connect: calls fail until the node serves the socket, and connect again
// on their own once it does.
func Dial(socket string) (*Client, error) {
	path, err := filepath.Abs(socket)
	if err != nil {
		return nil, fmt.Errorf("chunk socket: %w", err)
	}
	conn, err := grpc.NewClient("unix://"+path,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  minReconnectDelay,
				Multiplier: backoff.DefaultConfig.Multiplier,
				Jitter:     backoff.DefaultConfig.Jitter,
				MaxDelay:   maxReconnectDelay,
			},
			MinConnectTimeout: connectTimeout,
		}))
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
func (c *Client) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	resp, err := c.rpc.Get(ctx, &chunkv1.GetRequest{Address: addr.Bytes()})
	if err != nil {
		return nil, transportError(ctx, err)
	}
	switch r := resp.GetResult().(type) {
	case *chunkv1.GetResponse_Chunk:
		return swarm.NewChunk(addr, r.Chunk.GetData()), nil
	case *chunkv1.GetResponse_Error:
		return nil, chunkError(addr, r.Error)
	default:
		return nil, internal(addr, "get: reply with neither a chunk nor an error")
	}
}

// Put pushes the stamped chunk at addr and returns the node's receipt, or a
// *node.ChunkError with the node's code.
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

// chunkError is the node's error as the handlers see it in-process: its code
// and message, and the bee errors its reason stands for. A code the SWIP does
// not define is INTERNAL.
func chunkError(addr swarm.Address, e *chunkv1.ChunkError) error {
	code := node.ChunkErrorCode(e.GetCode())
	if code < node.ChunkErrorNotFound || code > node.ChunkErrorInternal {
		code = node.ChunkErrorInternal
	}
	return &node.ChunkError{Address: addr, Code: code, Err: &nodeError{
		message: e.GetMessage(),
		causes:  causes(code, e.GetReason()),
	}}
}

// nodeError is an error of the node: the message it sent, and the bee errors
// it stands for, which errors.Is finds.
type nodeError struct {
	message string
	causes  []error
}

func (e *nodeError) Error() string { return e.message }

func (e *nodeError) Unwrap() []error { return e.causes }

// reasonErrors are the bee errors the SWIP names its reasons after.
var reasonErrors = map[chunkv1.Reason]error{
	chunkv1.Reason_INVALID_CHUNK_ADDRESS: node.ErrChunkInvalidAddress,
	chunkv1.Reason_INVALID_CHUNK_DATA:    node.ErrChunkInvalidData,
	chunkv1.Reason_STAMP_INVALID:         postage.ErrStampInvalid,
	chunkv1.Reason_OWNER_MISMATCH:        postage.ErrOwnerMismatch,
	chunkv1.Reason_BUCKET_MISMATCH:       postage.ErrBucketMismatch,
	chunkv1.Reason_INVALID_INDEX:         postage.ErrInvalidIndex,
	chunkv1.Reason_STORAGE_NOT_FOUND:     storage.ErrNotFound,
	chunkv1.Reason_NOT_USABLE:            postage.ErrNotUsable,
	chunkv1.Reason_CHAIN_DISABLED:        postage.ErrChainDisabled,
	chunkv1.Reason_NO_PEER_FOUND:         topology.ErrNotFound,
	chunkv1.Reason_COULD_NOT_SYNC:        pusher.ErrCouldNotSync,
}

// causes returns the bee errors behind a code and reason. A reason this
// client does not know has none, as an unspecified one.
func causes(code node.ChunkErrorCode, reason chunkv1.Reason) []error {
	if code == node.ChunkErrorNotFound {
		// The chunk itself: the code needs no reason.
		return []error{storage.ErrNotFound}
	}
	err, ok := reasonErrors[reason]
	if !ok {
		return nil
	}
	if code == node.ChunkErrorUnavailable &&
		(reason == chunkv1.Reason_STORAGE_NOT_FOUND || reason == chunkv1.Reason_NOT_USABLE) {
		// A batch the node may still learn about.
		return []error{node.ErrPostageNotSynced, err}
	}
	return []error{err}
}

func internal(addr swarm.Address, msg string) error {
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
