// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy/getter"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/gorilla/websocket"
	"golang.org/x/sync/errgroup"
)

// The chunk stream's limits and timings, bee's (pkg/api/chunk_stream.go and
// its WsPingPeriod).
const (
	streamReadTimeout           = 15 * time.Minute
	chunkDeliveryWriteDeadline  = 5 * time.Minute
	chunkDownloadRequestTimeout = getter.DefaultFetchTimeout
	chunkStreamCloseDeadline    = 250 * time.Millisecond
	streamPingPeriod            = 60 * time.Second

	defaultStreamSubWorkers = 8
	maxStreamQueueSize      = 1024
	maxStreamFrameSize      = 8 * 1024

	// chunkStreamSubprotocol is bee's name for the protocol and its version
	// in the websocket handshake.
	chunkStreamSubprotocol = "bee-chunk-stream-v1"
)

var (
	errStreamShutdown = errors.New("node shutting down")
	errRelayEnded     = errors.New("stream ended")
)

// streamRequest is a /chunks/stream handshake the envelope serves itself:
// the connection's batch, if any.
type streamRequest struct {
	batchID []byte
}

// inProcessChunkStream reports whether a GET /chunks/stream request is one
// the envelope serves itself, and returns it: a websocket upgrade, with a
// node and its stamping state to serve it, and the headers bee's
// chunkStreamHandler reads parsing as bee parses them. Bee gets requests it
// refuses (no upgrade, a Swarm-Tag, a malformed header or cache parameter)
// and a stream whose downloads skip the cache by default (Swarm-Cache: false
// or cache=false): the node's retrieval always caches, so only bee can serve
// those. A single download that skips the cache on a stream the envelope
// serves goes to bee on a stream of its own (relayGet).
func (api *Api) inProcessChunkStream(r *http.Request) (streamRequest, bool) {
	if api.chunks == nil || api.stamping == nil || r.Method != http.MethodGet || !websocket.IsWebSocketUpgrade(r) {
		return streamRequest{}, false
	}
	var req streamRequest
	if _, present := r.Header[beeapi.SwarmPostageBatchIdHeader]; present {
		id, err := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
		if err != nil {
			return streamRequest{}, false
		}
		req.batchID = id
	}
	cacheHeader, cacheSet, ok := headerBool(r, beeapi.SwarmCacheHeader)
	if !ok {
		return streamRequest{}, false
	}
	if _, present := r.Header[beeapi.SwarmTagHeader]; present || r.URL.Query().Get("swarm-tag") != "" {
		return streamRequest{}, false
	}
	cache := true
	if q := r.URL.Query().Get("cache"); q != "" {
		c, err := strconv.ParseBool(q)
		if err != nil {
			return streamRequest{}, false
		}
		cache = c
	}
	if cacheSet {
		cache = cacheHeader
	}
	if !cache {
		return streamRequest{}, false
	}
	return req, true
}

// chunkStreamHandler mirrors bee's GET /chunks/stream, but answers the
// stream's requests itself: downloads from the node's netstore through its
// RPC service, uploads stamped with the node's stamping state, or with the
// client's stamp, and pushed through the RPC service, with bee's statuses
// and messages. The handshake checks the connection's batch as bee does,
// and the stream runs until the client closes it, a reply can't be written,
// or the envelope stops (bee's "node shutting down" close frame).
func (api *Api) chunkStreamHandler(w http.ResponseWriter, r *http.Request, req streamRequest) {
	if len(req.batchID) > 0 {
		// Check the connection batch up front, as bee does, so a bad batch
		// fails the handshake instead of every upload that relies on it.
		if _, _, err := api.newStamper(req.batchID); err != nil {
			api.log().Debug("get stamper failed", "error", err)
			switch {
			case errors.Is(err, errBatchUnusable) || errors.Is(err, postage.ErrNotUsable):
				jsonhttp.UnprocessableEntity(w, msgBatchNotUsable)
			case errors.Is(err, postage.ErrNotFound):
				jsonhttp.NotFound(w, msgBatchNotFound)
			default:
				jsonhttp.InternalServerError(w, "cannot get batch")
			}
			return
		}
	}

	upgrader := websocket.Upgrader{
		ReadBufferSize:  swarm.SocMaxChunkSize,
		WriteBufferSize: swarm.SocMaxChunkSize,
		CheckOrigin:     func(r *http.Request) bool { return checkOrigin(r, api.corsAllowedOrigins) },
		Subprotocols:    []string{chunkStreamSubprotocol},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		api.log().Debug("chunk stream: upgrade failed", "error", err)
		api.log().Error(nil, "chunk stream: upgrade failed")
		return
	}

	quit, done := api.streams.start()
	defer done()
	cs := &chunkStream{
		api:          api,
		conn:         conn,
		quit:         quit,
		defaultBatch: req.batchID,
		getQueue:     make(chan *pb.GetRequest, maxStreamQueueSize),
		putQueue:     make(chan *pb.PutRequest, maxStreamQueueSize),
	}
	cs.run()
}

// chunkStream serves one /chunks/stream connection, as bee's does: a reader
// queues requests, separate worker pools answer downloads and uploads, and
// every reply is a write under writeMu.
type chunkStream struct {
	api          *Api
	conn         *websocket.Conn
	quit         <-chan struct{}
	defaultBatch []byte
	getQueue     chan *pb.GetRequest
	putQueue     chan *pb.PutRequest
	writeMu      sync.Mutex

	eg *errgroup.Group
	// relay is the stream to bee for downloads that skip the cache, opened
	// on the first; nil until then. relayEnded is set when the stream ends.
	// relayMu guards both; relayWriteMu orders the writes on relay.
	relayMu      sync.Mutex
	relay        *websocket.Conn
	relayEnded   bool
	relayWriteMu sync.Mutex
}

// run serves the stream until it ends. The first error ends it: a reader
// error, including a clean close by the client, a failed reply write, the
// end of the relay to bee, or the envelope stopping. A request that fails is
// answered and does not end the stream.
func (cs *chunkStream) run() {
	cs.conn.SetReadLimit(maxStreamFrameSize)
	cs.setKeepaliveHandlers()

	eg, ctx := errgroup.WithContext(context.Background())
	cs.eg = eg
	eg.Go(func() error { return cs.watch(ctx) })
	eg.Go(func() error { return cs.ping(ctx) })
	for range defaultStreamSubWorkers {
		eg.Go(func() error { return serveQueue(ctx, cs.getQueue, cs.handleGet) })
		eg.Go(func() error { return serveQueue(ctx, cs.putQueue, cs.handlePut) })
	}
	eg.Go(func() error { return cs.read(ctx) })

	if err := eg.Wait(); err != nil {
		cs.api.log().Debug("chunk stream: ended", "error", err)
	}
}

// serveQueue answers requests from queue until ctx ends. Queued requests are
// left behind when the stream ends.
func serveQueue[T any](ctx context.Context, queue <-chan T, handle func(context.Context, T) error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case req := <-queue:
			if err := handle(ctx, req); err != nil {
				return err
			}
		}
	}
}

// watch closes the socket, and the relay to bee, when the stream ends, which
// is the only thing that releases a blocked read or write, and sends a close
// frame first when the envelope stops.
func (cs *chunkStream) watch(ctx context.Context) error {
	var err error
	select {
	case <-cs.quit:
		cs.sendClose(websocket.CloseGoingAway, "node shutting down")
		err = errStreamShutdown
	case <-ctx.Done():
	}
	_ = cs.conn.Close()
	cs.relayMu.Lock()
	cs.relayEnded = true
	if cs.relay != nil {
		_ = cs.relay.Close()
	}
	cs.relayMu.Unlock()
	return err
}

// ping keeps a client that is only waiting for replies within the read
// deadline: its pongs extend it.
func (cs *chunkStream) ping(ctx context.Context) error {
	ticker := time.NewTicker(streamPingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			err := cs.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(chunkDeliveryWriteDeadline))
			if keepaliveWriteFailed(err) {
				return fmt.Errorf("write ping: %w", err)
			}
		}
	}
}

// keepaliveWriteFailed reports whether a keepalive write error ends the
// stream: not a timeout, which a keepalive queued behind replies to a client
// that paused reading may hit, and not a write after the close frame.
func keepaliveWriteFailed(err error) bool {
	if err == nil || errors.Is(err, websocket.ErrCloseSent) {
		return false
	}
	var netErr net.Error
	return !errors.As(err, &netErr) || !netErr.Timeout()
}

// setKeepaliveHandlers makes pongs and client pings extend the read
// deadline, as requests do, and gives a pong a reply's write deadline.
func (cs *chunkStream) setKeepaliveHandlers() {
	extend := func() error {
		return cs.conn.SetReadDeadline(time.Now().Add(streamReadTimeout))
	}
	cs.conn.SetPongHandler(func(string) error { return extend() })
	cs.conn.SetPingHandler(func(data string) error {
		_ = extend()
		err := cs.conn.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(chunkDeliveryWriteDeadline))
		if keepaliveWriteFailed(err) {
			return fmt.Errorf("write pong: %w", err)
		}
		return nil
	})
}

// read queues requests until the stream ends. It always returns an error, so
// that a client closing the stream ends the group.
func (cs *chunkStream) read(ctx context.Context) error {
	for {
		if err := cs.conn.SetReadDeadline(time.Now().Add(streamReadTimeout)); err != nil {
			return fmt.Errorf("set read deadline: %w", err)
		}
		mt, msg, err := cs.conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read message: %w", err)
		}
		if mt != websocket.BinaryMessage {
			cs.sendClose(websocket.CloseUnsupportedData, "invalid message type")
			return fmt.Errorf("unexpected message type %d", mt)
		}

		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil {
			cs.sendClose(websocket.CloseUnsupportedData, "invalid protobuf request")
			return fmt.Errorf("unmarshal request: %w", err)
		}

		// A request is answered by echoing its address, so one without a
		// body has nothing to answer with.
		switch body := req.GetBody().(type) {
		case *pb.Request_Get:
			err = enqueue(ctx, cs, cs.getQueue, body.Get, getResponse(body.Get.Address, pb.Status_STATUS_BUSY, nil, "request queue full"))
		case *pb.Request_Put:
			err = enqueue(ctx, cs, cs.putQueue, body.Put, putResponse(body.Put.Address, pb.Status_STATUS_BUSY, "request queue full"))
		default:
			cs.sendClose(websocket.CloseUnsupportedData, "missing request body")
			return errors.New("request has no body")
		}
		if err != nil {
			return fmt.Errorf("enqueue request: %w", err)
		}
	}
}

// enqueue queues req, or answers it with busy when the queue is full.
func enqueue[T any](ctx context.Context, cs *chunkStream, queue chan<- T, req T, busy *pb.Response) error {
	select {
	case queue <- req:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return cs.send(busy)
	}
}

// send writes a reply. An error means the stream can no longer be written to.
func (cs *chunkStream) send(resp *pb.Response) error {
	data, err := resp.Marshal()
	if err != nil {
		return fmt.Errorf("marshal response: %w", err)
	}
	return cs.sendRaw(data)
}

// sendRaw writes a marshaled reply.
func (cs *chunkStream) sendRaw(data []byte) error {
	cs.writeMu.Lock()
	defer cs.writeMu.Unlock()
	if err := cs.conn.SetWriteDeadline(time.Now().Add(chunkDeliveryWriteDeadline)); err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}
	if err := cs.conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		return fmt.Errorf("write response: %w", err)
	}
	return nil
}

func (cs *chunkStream) sendClose(code int, text string) {
	_ = cs.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, text), time.Now().Add(chunkStreamCloseDeadline))
}

func getResponse(address []byte, status pb.Status, data []byte, errMsg string) *pb.Response {
	return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
		Address: address,
		Status:  status,
		Data:    data,
		Error:   errMsg,
	}}}
}

func putResponse(address []byte, status pb.Status, errMsg string) *pb.Response {
	return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
		Address: address,
		Status:  status,
		Error:   errMsg,
	}}}
}

// handleGet answers a download request, as bee's does, with the node's
// retrieval, which caches what it fetches: a request that skips the cache
// goes to bee (relayGet). It returns only a reply write error, or the
// relay's.
func (cs *chunkStream) handleGet(streamCtx context.Context, req *pb.GetRequest) error {
	if len(req.Address) != swarm.HashSize {
		return cs.send(getResponse(req.Address, pb.Status_STATUS_BAD_REQUEST, nil, "invalid chunk address length"))
	}
	addr := swarm.NewAddress(req.Address)
	if addr.IsEmpty() {
		return cs.send(getResponse(req.Address, pb.Status_STATUS_BAD_REQUEST, nil, "chunk address must not be all zeros"))
	}
	if req.Cache == pb.CacheOption_CACHE_DISABLE {
		return cs.relayGet(streamCtx, req)
	}

	ctx, cancel := context.WithTimeout(streamCtx, chunkDownloadRequestTimeout)
	chunk, err := cs.api.chunks.Get(ctx, addr)
	cancel()
	if err != nil {
		var (
			status = pb.Status_STATUS_ERROR
			errMsg string
		)
		switch {
		case errors.Is(err, storage.ErrNotFound):
			status, errMsg = pb.Status_STATUS_NOT_FOUND, "chunk not found"
		case errors.Is(err, topology.ErrNotFound):
			status, errMsg = pb.Status_STATUS_UNAVAILABLE, "chunk could not be retrieved because no usable peer was available"
		case errors.Is(err, context.DeadlineExceeded):
			errMsg = "chunk retrieval timed out"
		default:
			errMsg = "read chunk failed"
		}
		cs.api.log().Debug("chunk stream: read chunk failed", "address", addr, "error", err)
		return cs.send(getResponse(req.Address, status, nil, errMsg))
	}
	return cs.send(getResponse(req.Address, pb.Status_STATUS_OK, chunk.Data(), ""))
}

// relayGet sends a download that skips the cache to bee, on a stream to bee
// opened for the first and kept until this one ends. Bee's reply is relayed
// to the client as it comes (relayReplies), and bee echoes the address, as
// the client expects. If bee can't be reached the request is answered with
// bee's answer for a failed read, and the next one tries again.
func (cs *chunkStream) relayGet(ctx context.Context, req *pb.GetRequest) error {
	data, err := (&pb.Request{Body: &pb.Request_Get{Get: req}}).Marshal()
	if err != nil {
		return fmt.Errorf("marshal relayed request: %w", err)
	}
	conn, err := cs.relayConn(ctx)
	if errors.Is(err, errRelayEnded) {
		return nil
	}
	if err != nil {
		cs.api.log().Debug("chunk stream: relay to bee failed", "error", err)
		return cs.send(getResponse(req.Address, pb.Status_STATUS_ERROR, nil, "read chunk failed"))
	}
	cs.relayWriteMu.Lock()
	defer cs.relayWriteMu.Unlock()
	if err := conn.SetWriteDeadline(time.Now().Add(chunkDeliveryWriteDeadline)); err != nil {
		return fmt.Errorf("relay: set write deadline: %w", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		return fmt.Errorf("relay: write request: %w", err)
	}
	return nil
}

// relayConn returns the stream to bee, opening it if it isn't open, or
// errRelayEnded once this stream has ended. Workers that open it at once
// keep the first.
func (cs *chunkStream) relayConn(ctx context.Context) (*websocket.Conn, error) {
	cs.relayMu.Lock()
	conn, ended := cs.relay, cs.relayEnded
	cs.relayMu.Unlock()
	switch {
	case ended:
		return nil, errRelayEnded
	case conn != nil:
		return conn, nil
	}

	conn, err := cs.dialBee(ctx)
	if err != nil {
		return nil, err
	}
	cs.relayMu.Lock()
	defer cs.relayMu.Unlock()
	switch {
	case cs.relayEnded:
		_ = conn.Close()
		return nil, errRelayEnded
	case cs.relay != nil:
		_ = conn.Close()
		return cs.relay, nil
	}
	cs.relay = conn
	// The stream hasn't ended, so the group is still waiting.
	cs.eg.Go(func() error { return cs.relayReplies(conn) })
	return conn, nil
}

// dialBee opens a chunk stream to bee's API, which must select the
// protocol: an older bee would push the requests as chunks.
func (cs *chunkStream) dialBee(ctx context.Context) (*websocket.Conn, error) {
	u := *cs.api.beeURL
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	default:
		u.Scheme = "ws"
	}
	u.Path = "/chunks/stream"
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   swarm.SocMaxChunkSize,
		WriteBufferSize:  swarm.SocMaxChunkSize,
		Subprotocols:     []string{chunkStreamSubprotocol},
	}
	conn, resp, err := dialer.DialContext(ctx, u.String(), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	if conn.Subprotocol() != chunkStreamSubprotocol {
		_ = conn.Close()
		return nil, fmt.Errorf("bee selected subprotocol %q", conn.Subprotocol())
	}
	return conn, nil
}

// relayReplies writes bee's replies on the relay to the client until the
// relay ends, which ends the stream: requests relayed would go unanswered.
func (cs *chunkStream) relayReplies(conn *websocket.Conn) error {
	for {
		mt, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("relay: read reply: %w", err)
		}
		if mt != websocket.BinaryMessage {
			continue
		}
		if err := cs.sendRaw(msg); err != nil {
			return err
		}
	}
}

// chunkForAddress rebuilds an uploaded chunk and checks that it is the chunk
// the request names, as bee does: a CAC if the data makes that address,
// otherwise a SOC valid for it.
func chunkForAddress(address, data []byte) (swarm.Chunk, bool) {
	want := swarm.NewAddress(address)
	if ch, err := cac.NewWithDataSpan(data); err == nil && ch.Address().Equal(want) {
		return ch, true
	}
	ch := swarm.NewChunk(want, data)
	if _, err := soc.FromChunkValidate(ch); err != nil {
		return nil, false
	}
	return ch, true
}

// handlePut answers an upload request as bee's does, but stamps the chunk
// with the node's stamping state (or checks the client's stamp) and pushes
// it with the node's RPC service. It returns only a reply write error.
func (cs *chunkStream) handlePut(streamCtx context.Context, req *pb.PutRequest) error {
	reply := func(status pb.Status, errMsg string) error {
		return cs.send(putResponse(req.Address, status, errMsg))
	}

	if len(req.Address) != swarm.HashSize {
		return reply(pb.Status_STATUS_BAD_REQUEST, "invalid chunk address length")
	}
	if len(req.Data) < swarm.SpanSize {
		return reply(pb.Status_STATUS_BAD_REQUEST, "insufficient data for chunk")
	}
	chunk, ok := chunkForAddress(req.Address, req.Data)
	if !ok {
		return reply(pb.Status_STATUS_BAD_REQUEST, "address does not match chunk data")
	}

	// Stamping spends a slot in the batch, so a request still queued when
	// the stream ends must not be stamped: its chunk would never be pushed.
	select {
	case <-streamCtx.Done():
		return nil
	default:
	}

	stamp, err := cs.stamp(req, chunk)
	if err != nil {
		cs.api.log().Debug("chunk stream: stamp failed", "address", chunk.Address(), "error", err)
		return reply(stampErrorReply(err))
	}

	// Uploads are always direct: the reply waits for the push, with no time
	// limit of its own, as in bee.
	if _, err := cs.api.chunks.Put(streamCtx, chunk.Address(), chunk.Data(), stamp); err != nil {
		cs.api.log().Debug("chunk stream: direct upload push failed", "address", chunk.Address(), "error", err)
		return reply(streamPushError(err))
	}
	return reply(pb.Status_STATUS_OK, "")
}

// streamPushError maps a Put error to bee's reply. Bee's direct upload
// reports every push failure as "chunk push failed"; the node also refuses
// a stamp before pushing (putRejected), where bee's pusher would fail the
// push, but for a batch it doesn't know yet or thinks unusable, which bee
// answers before stamping.
func streamPushError(err error) (pb.Status, string) {
	if putRejected(err) {
		switch {
		case errors.Is(err, postage.ErrNotUsable), errors.Is(err, node.ErrPostageNotSynced):
			return pb.Status_STATUS_BAD_REQUEST, msgBatchNotUsable
		case errors.Is(err, storage.ErrNotFound), errors.Is(err, postage.ErrNotFound):
			return pb.Status_STATUS_BAD_REQUEST, msgBatchNotFound
		}
	}
	return pb.Status_STATUS_ERROR, "chunk push failed"
}

// Upload request errors. Each is answered with STATUS_BAD_REQUEST and its
// text, as in bee.
var (
	errStreamMissingBatch       = errors.New("missing postage stamp or batch id")
	errStreamInvalidBatchID     = errors.New("invalid batch id")
	errStreamBatchMismatch      = errors.New("batch id differs from the connection batch")
	errStreamStampBatchMismatch = errors.New("stamp batch differs from the connection batch")
	errStreamInvalidStamp       = errors.New("invalid postage stamp")
	errStreamIdentityAddress    = errors.New("cannot compute identity address")

	streamRequestErrors = []error{
		errStreamMissingBatch,
		errStreamInvalidBatchID,
		errStreamBatchMismatch,
		errStreamStampBatchMismatch,
		errStreamInvalidStamp,
		errStreamIdentityAddress,
	}
)

// stampErrorReply returns the status and message that answer a stamping
// error, as bee's does.
func stampErrorReply(err error) (pb.Status, string) {
	for _, reqErr := range streamRequestErrors {
		if errors.Is(err, reqErr) {
			return pb.Status_STATUS_BAD_REQUEST, reqErr.Error()
		}
	}
	switch {
	case errors.Is(err, errBatchUnusable) || errors.Is(err, postage.ErrNotUsable):
		return pb.Status_STATUS_BAD_REQUEST, msgBatchNotUsable
	case errors.Is(err, postage.ErrNotFound) || errors.Is(err, storage.ErrNotFound):
		return pb.Status_STATUS_BAD_REQUEST, msgBatchNotFound
	case errors.Is(err, postage.ErrBucketFull):
		return pb.Status_STATUS_ERROR, msgBatchOverissued
	default:
		return pb.Status_STATUS_ERROR, "failed to stamp chunk"
	}
}

// stamp returns the serialized stamp for an uploaded chunk: the stamp the
// client signed, or one the node signs with the request's batch or the
// connection's.
func (cs *chunkStream) stamp(req *pb.PutRequest, chunk swarm.Chunk) ([]byte, error) {
	if len(req.Stamp) > 0 {
		return cs.presignedStamp(req.Stamp, chunk.Address())
	}
	return cs.nodeStamp(req.BatchId, chunk)
}

// presignedStamp checks a stamp the client signed, as bee does: the
// connection's batch pins it too, the batch must be known, and the stamp
// valid for the chunk (bucket, index and signer).
func (cs *chunkStream) presignedStamp(raw []byte, addr swarm.Address) ([]byte, error) {
	stamp := &postage.Stamp{}
	if err := stamp.UnmarshalBinary(raw); err != nil {
		return nil, fmt.Errorf("%w: %w", errStreamInvalidStamp, err)
	}
	if len(cs.defaultBatch) > 0 && !bytes.Equal(stamp.BatchID(), cs.defaultBatch) {
		return nil, errStreamStampBatchMismatch
	}
	batch, err := cs.api.stamping.Batches.Get(stamp.BatchID())
	if err != nil {
		return nil, fmt.Errorf("get batch: %w", err)
	}
	if err := stamp.Valid(addr, batch.Owner, batch.Depth, batch.BucketDepth, batch.Immutable); err != nil {
		return nil, fmt.Errorf("%w: %w", errStreamInvalidStamp, err)
	}
	return raw, nil
}

// nodeStamp stamps a chunk with the request's batch, or the connection's,
// as bee does, with the node's stamping state.
func (cs *chunkStream) nodeStamp(requestBatch []byte, chunk swarm.Chunk) ([]byte, error) {
	batchID := requestBatch
	if len(batchID) == 0 {
		batchID = cs.defaultBatch
	}
	if len(batchID) == 0 {
		return nil, errStreamMissingBatch
	}
	if len(batchID) != swarm.HashSize {
		return nil, errStreamInvalidBatchID
	}
	if len(cs.defaultBatch) > 0 && !bytes.Equal(batchID, cs.defaultBatch) {
		return nil, errStreamBatchMismatch
	}

	idAddr, err := storage.IdentityAddress(chunk)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errStreamIdentityAddress, err)
	}
	stamper, save, err := cs.api.newStamper(batchID)
	if err != nil {
		return nil, fmt.Errorf("get stamper: %w", err)
	}
	stamp, err := stamper.Stamp(chunk.Address(), idAddr)
	if err != nil {
		return nil, fmt.Errorf("stamp chunk: %w", err)
	}
	if err := save(); err != nil {
		cs.api.log().Debug("chunk stream: save stamp state failed", "error", err)
	}
	b, err := stamp.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("stamp chunk: %w", err)
	}
	return b, nil
}

// streamSet ends the chunk streams when the envelope stops. Their
// connections are hijacked, so the HTTP server's shutdown doesn't wait for
// them. A nil set never ends a stream.
type streamSet struct {
	mu     sync.Mutex
	closed bool
	quit   chan struct{}
	wg     sync.WaitGroup
}

func newStreamSet() *streamSet {
	return &streamSet{quit: make(chan struct{})}
}

// start registers a stream, and returns the channel closed when it must end
// and the function to call once it has.
func (s *streamSet) start() (<-chan struct{}, func()) {
	if s == nil {
		return nil, func() {}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.quit, func() {}
	}
	s.wg.Add(1)
	return s.quit, s.wg.Done
}

// close ends the streams and waits up to timeout for them to end.
func (s *streamSet) close(timeout time.Duration) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.quit)
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}
