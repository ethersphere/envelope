// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package uploadqueue hands the chunks of finished deferred uploads, from
// the envelope's upload store, to the node, and records in the store what
// became of them.
//
// It runs no network protocol: the node pushes the chunk (pushsync), checks
// the storer's receipt, or keeps the chunk itself, all behind node.Chunks.Put.
// The queue only decides when to hand over a chunk and, from the error, to
// try again later or to give up. Nothing uses it yet.
package uploadqueue

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploadstore"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// concurrentPuts is how many chunks are with the node at once: as many
	// as bee pushes at once.
	concurrentPuts = pusher.ConcurrentPushes
	// maxAttempts is how many times a chunk that no storer in its
	// neighborhood took is handed over before it is given up, as bee tries
	// its deferred uploads.
	maxAttempts = pusher.DefaultRetryCount

	// unavailableDelay follows a put the node can't serve now (no peers,
	// postage not synced), as in bee.
	unavailableDelay = 5 * time.Second
	// failedDelay follows any other put that may be tried again.
	failedDelay = time.Second
	// stabilizedPoll is how often the node's warmup is checked.
	stabilizedPoll = time.Second
)

// Putter is the part of node.Chunks the queue uses.
type Putter interface {
	Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error)
}

// Store is the part of uploadstore.Store the queue uses.
type Store interface {
	IteratePending(ctx context.Context, fn func(uploadstore.PendingChunk) (stop bool, err error)) error
	IsPending(p uploadstore.PendingChunk) (bool, error)
	Report(p uploadstore.PendingChunk, state storage.ChunkState) error
	Ready() <-chan struct{}
}

// Options are what a Queue needs.
type Options struct {
	// Store holds the chunks. The queue must be its only reader of Ready.
	Store Store
	// Chunks is the node's chunk service, without any wait for peers of its
	// own: the queue does the waiting.
	Chunks Putter
	// Overlay is the node's overlay address, to tell the receipts of chunks
	// it kept itself.
	Overlay swarm.Address
	// Stabilized reports whether the node is past its warmup: no chunk is
	// handed over before, as in bee. Nil means it is.
	Stabilized func() bool
	Logger     log.Logger
}

// Queue hands over chunks from New until Close.
type Queue struct {
	Options
	logger log.Logger
	puts   *prometheus.CounterVec

	cancel context.CancelFunc
	done   chan struct{}

	slots chan struct{} // one value per chunk being handled
	retry chan struct{} // has a value once a chunk is to be tried again

	mu       sync.Mutex
	inFlight map[string]struct{} // chunks being handled, by ID
	attempts map[string]int      // puts that found no storer, by ID
}

// New starts a queue. It first hands over what the store still holds from
// before a restart.
func New(o Options) *Queue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &Queue{
		Options: o,
		logger:  o.Logger.WithName("uploadqueue").Register(),
		puts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "envelope",
			Subsystem: "upload_queue",
			Name:      "puts_total",
			Help:      "Chunks of deferred uploads handed to the node, by result: synced, stored (by the node itself), retry (counts once per try), could_not_sync (given up) and invalid (refused, such as for an expired batch).",
		}, []string{"result"}),
		cancel:   cancel,
		done:     make(chan struct{}),
		slots:    make(chan struct{}, concurrentPuts),
		retry:    make(chan struct{}, 1),
		inFlight: make(map[string]struct{}),
		attempts: make(map[string]int),
	}
	go q.run(ctx)
	return q
}

// Metrics returns the queue's metrics.
func (q *Queue) Metrics() []prometheus.Collector { return []prometheus.Collector{q.puts} }

// Close stops the queue and waits for the chunks being handled. The puts
// that are cut short stay in the store for the next start. Close the queue
// before its store and the node.
func (q *Queue) Close() error {
	q.cancel()
	<-q.done
	return nil
}

func (q *Queue) run(ctx context.Context) {
	defer close(q.done)

	for q.Stabilized != nil && !q.Stabilized() {
		if !sleep(ctx, stabilizedPoll) {
			return
		}
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		// One pass over all that is pending. A chunk that failed is tried
		// again in the next pass, so it never holds up the others.
		err := q.Store.IteratePending(ctx, func(p uploadstore.PendingChunk) (bool, error) {
			id := p.ID()
			if q.isInFlight(id) {
				return false, nil
			}
			select {
			case q.slots <- struct{}{}:
			case <-ctx.Done():
				return true, ctx.Err()
			}
			q.setInFlight(id)
			wg.Go(func() {
				again := q.handle(ctx, p)
				q.unsetInFlight(id)
				<-q.slots
				if again {
					// After unsetInFlight, or the pass it starts could skip
					// the chunk.
					select {
					case q.retry <- struct{}{}:
					default:
					}
				}
			})
			return false, nil
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			q.logger.Error(err, "reading pending chunks failed, trying again")
			if !sleep(ctx, unavailableDelay) {
				return
			}
			continue
		}
		select {
		case <-q.Store.Ready():
		case <-q.retry:
		case <-ctx.Done():
			return
		}
	}
}

// handle hands one chunk to the node and reports whether it is to be tried
// again. It then waits first, in the chunk's slot, so that a node that fails
// every put gets few of them.
func (q *Queue) handle(ctx context.Context, p uploadstore.PendingChunk) (again bool) {
	// The chunk may have been done after it was read and before it was marked
	// in flight here. Only its handler reports it, so now the answer stands.
	switch pending, err := q.Store.IsPending(p); {
	case err != nil:
		q.logger.Error(err, "reading a pending chunk failed, trying again later")
		return sleep(ctx, failedDelay)
	case !pending:
		return false
	}

	result, state, delay, err := q.put(ctx, p)
	if ctx.Err() != nil && err != nil {
		return false // cut short by Close
	}
	q.puts.WithLabelValues(result).Inc()

	fields := []any{"chunk_address", p.Chunk.Address(), "tag", p.TagID, "batch_id", hex.EncodeToString(p.Chunk.Stamp().BatchID())}
	if result == resultRetry {
		q.logger.Debug("chunk not taken, trying again later", append(fields, "error", err)...)
		return sleep(ctx, delay)
	}
	if err != nil {
		q.logger.Warning("chunk given up, it is not on the network", append(fields, "error", err)...)
	}
	// Even while closing: the node is done with the chunk.
	if err := q.Store.Report(p, state); err != nil {
		q.logger.Error(err, "recording a chunk failed, trying again later", fields...)
		return sleep(ctx, failedDelay)
	}
	q.mu.Lock()
	delete(q.attempts, p.ID())
	q.mu.Unlock()
	return false
}

// Results of a put, as in the metrics.
const (
	resultSynced       = "synced"
	resultStored       = "stored"
	resultRetry        = "retry"
	resultCouldNotSync = "could_not_sync"
	resultInvalid      = "invalid"
)

// put hands the chunk to the node. state is what to report to the store, and
// delay how long to wait instead for resultRetry.
func (q *Queue) put(ctx context.Context, p uploadstore.PendingChunk) (result string, state storage.ChunkState, delay time.Duration, err error) {
	stamp, err := p.Chunk.Stamp().MarshalBinary()
	if err != nil {
		return resultInvalid, storage.ChunkCouldNotSync, 0, err
	}
	receipt, err := q.Chunks.Put(ctx, p.Chunk.Address(), p.Chunk.Data(), stamp)
	if err == nil {
		if receipt.Storer.Equal(q.Overlay) {
			return resultStored, storage.ChunkStored, 0, nil
		}
		return resultSynced, storage.ChunkSynced, 0, nil
	}

	code := node.ChunkErrorInternal
	var chErr *node.ChunkError
	if errors.As(err, &chErr) {
		code = chErr.Code
	}
	switch {
	case code == node.ChunkErrorInvalid:
		// The same put would be refused again.
		return resultInvalid, storage.ChunkCouldNotSync, 0, err
	case errors.Is(err, pusher.ErrCouldNotSync) && q.attempt(p.ID()) >= maxAttempts:
		return resultCouldNotSync, storage.ChunkCouldNotSync, 0, err
	case code == node.ChunkErrorUnavailable:
		return resultRetry, 0, unavailableDelay, err
	default:
		return resultRetry, 0, failedDelay, err
	}
}

// attempt counts a put of the chunk that found no storer.
func (q *Queue) attempt(id string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.attempts[id]++
	return q.attempts[id]
}

func (q *Queue) isInFlight(id string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, ok := q.inFlight[id]
	return ok
}

func (q *Queue) setInFlight(id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inFlight[id] = struct{}{}
}

func (q *Queue) unsetInFlight(id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.inFlight, id)
}

// sleep waits for d and reports whether ctx lasted as long.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
