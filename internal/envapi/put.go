// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
)

// noPeerRetryDelay is how long a put waits before it tries again when the
// node has no peer to push to, as bee's direct upload does.
const noPeerRetryDelay = 5 * time.Second

// waitForPeers is the node's RPC service with a Put that waits for peers.
// The node's Put fails at once when there is no peer to push to (the SWIP's
// UNAVAILABLE); bee's API waits for one until the request ends instead, and
// so does the envelope, to answer as bee does.
type waitForPeers struct {
	node.RPCService
	delay time.Duration
}

func (w waitForPeers) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	for {
		receipt, err := w.RPCService.Put(ctx, addr, data, stamp)
		if !errors.Is(err, topology.ErrNotFound) {
			return receipt, err
		}
		select {
		case <-time.After(w.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// putRejected reports whether the node refused a put for its address, data
// or stamp before pushing it. While the node's postage sync runs, the node
// answers UNAVAILABLE for a batch it doesn't know yet, or thinks too new,
// where bee's API answers as for an unknown or unusable batch: the envelope
// answers as bee does.
func putRejected(err error) bool {
	var chErr *node.ChunkError
	if !errors.As(err, &chErr) {
		return false
	}
	return chErr.Code == node.ChunkErrorInvalid || errors.Is(err, node.ErrPostageNotSynced)
}
