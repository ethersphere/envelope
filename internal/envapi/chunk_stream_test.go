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
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storage/inmemstore"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/gorilla/websocket"
)

// streamEnv starts the envelope with chunks and the stamping state of e, in
// front of bee, and returns its URL.
func streamEnv(t *testing.T, e *stampingEnv, chunks node.RPCService, bee http.Handler) (string, *Api) {
	t.Helper()
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, chunks: chunks, stamping: e.stamping, streams: newStreamSet()}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	t.Cleanup(func() { api.streams.close(time.Second) })
	return env.URL, api
}

// dialStream opens a chunk stream on base, offering bee's subprotocol.
func dialStream(t *testing.T, base string, header http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	d := websocket.Dialer{Subprotocols: []string{chunkStreamSubprotocol}, HandshakeTimeout: 5 * time.Second}
	conn, resp, err := d.DialContext(t.Context(), "ws"+strings.TrimPrefix(base, "http")+"/chunks/stream", header)
	if conn != nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, resp, err
}

// mustDialStream opens a chunk stream on base, which must select bee's
// subprotocol.
func mustDialStream(t *testing.T, base string, header http.Header) *websocket.Conn {
	t.Helper()
	conn, resp, err := dialStream(t, base, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("dial: %v (status %d)", err, status)
	}
	if conn.Subprotocol() != chunkStreamSubprotocol {
		t.Fatalf("subprotocol %q, want %q", conn.Subprotocol(), chunkStreamSubprotocol)
	}
	return conn
}

// roundTrip sends req on conn and returns the reply.
func roundTrip(t *testing.T, conn *websocket.Conn, req *pb.Request) *pb.Response {
	t.Helper()
	data, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.NetConn().SetDeadline(time.Now().Add(10 * time.Second))
	if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		t.Fatalf("write: %v", err)
	}
	mt, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if mt != websocket.BinaryMessage {
		t.Fatalf("message type %d, want binary", mt)
	}
	resp := &pb.Response{}
	if err := resp.Unmarshal(msg); err != nil {
		t.Fatal(err)
	}
	return resp
}

func getReq(addr []byte, cache pb.CacheOption) *pb.Request {
	return &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{Address: addr, Cache: cache}}}
}

func putReq(addr, data, stamp, batchID []byte) *pb.Request {
	return &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{Address: addr, Data: data, Stamp: stamp, BatchId: batchID}}}
}

// wantGet checks a get reply.
func wantGet(t *testing.T, resp *pb.Response, addr []byte, status pb.Status, data []byte, msg string) {
	t.Helper()
	g := resp.GetGet()
	if g == nil {
		t.Fatalf("reply %v, want a get reply", resp)
	}
	if !bytes.Equal(g.Address, addr) || g.Status != status || !bytes.Equal(g.Data, data) || g.Error != msg {
		t.Fatalf("get reply: address %x, status %v, %d bytes, %q; want %x, %v, %d bytes, %q", g.Address, g.Status, len(g.Data), g.Error, addr, status, len(data), msg)
	}
}

// wantPut checks a put reply.
func wantPut(t *testing.T, resp *pb.Response, addr []byte, status pb.Status, msg string) {
	t.Helper()
	p := resp.GetPut()
	if p == nil {
		t.Fatalf("reply %v, want a put reply", resp)
	}
	if !bytes.Equal(p.Address, addr) || p.Status != status || p.Error != msg {
		t.Fatalf("put reply: address %x, status %v, %q; want %x, %v, %q", p.Address, p.Status, p.Error, addr, status, msg)
	}
}

func testChunk(t *testing.T, payload string) swarm.Chunk {
	t.Helper()
	ch, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

// clientStamp signs a stamp for ch with the batch of e, as a client holding
// the batch key would.
func clientStamp(t *testing.T, e *stampingEnv, ch swarm.Chunk) []byte {
	t.Helper()
	issuer := postage.NewStampIssuer("client", "", e.batch.id, big.NewInt(1000), e.batch.depth, e.batch.bucketDepth, 0, e.batch.immutable)
	idAddr, err := storage.IdentityAddress(ch)
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := postage.NewStamper(inmemstore.New(), issuer, e.signer).Stamp(ch.Address(), idAddr)
	if err != nil {
		t.Fatal(err)
	}
	b, err := stamp.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestChunkStreamPutGet checks a stream served in-process: bee's protocol
// selected, uploads stamped by the node with the connection's batch or the
// request's, or with the client's stamp, and pushed with a stamp valid for
// the chunk; downloads of what was pushed; bee untouched.
func TestChunkStreamPutGet(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	bee := &fakeBee{}
	env, _ := streamEnv(t, e, chunks, bee)

	conn := mustDialStream(t, env, http.Header{"Swarm-Postage-Batch-Id": {hex.EncodeToString(e.batch.id)}})
	ch := testChunk(t, "stream me")
	wantPut(t, roundTrip(t, conn, putReq(ch.Address().Bytes(), ch.Data(), nil, nil)), ch.Address().Bytes(), pb.Status_STATUS_OK, "")
	wantGet(t, roundTrip(t, conn, getReq(ch.Address().Bytes(), pb.CacheOption_CACHE_DEFAULT)), ch.Address().Bytes(), pb.Status_STATUS_OK, ch.Data(), "")
	wantGet(t, roundTrip(t, conn, getReq(ch.Address().Bytes(), pb.CacheOption_CACHE_ENABLE)), ch.Address().Bytes(), pb.Status_STATUS_OK, ch.Data(), "")

	same := testChunk(t, "request batch, same as the connection's")
	wantPut(t, roundTrip(t, conn, putReq(same.Address().Bytes(), same.Data(), nil, e.batch.id)), same.Address().Bytes(), pb.Status_STATUS_OK, "")
	signed := testChunk(t, "client stamp")
	wantPut(t, roundTrip(t, conn, putReq(signed.Address().Bytes(), signed.Data(), clientStamp(t, e, signed), nil)), signed.Address().Bytes(), pb.Status_STATUS_OK, "")

	// Without a connection batch, the request names it.
	free := mustDialStream(t, env, nil)
	other := testChunk(t, "request batch")
	wantPut(t, roundTrip(t, free, putReq(other.Address().Bytes(), other.Data(), nil, e.batch.id)), other.Address().Bytes(), pb.Status_STATUS_OK, "")

	if chunks.pushes != 4 {
		t.Errorf("%d chunks pushed, want 4", chunks.pushes)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want the stream in-process", bee.method, bee.path)
	}
}

// TestChunkStreamStamps checks that the stamp pushed with a chunk the node
// stamps is valid for it and the batch, and that a client's stamp is pushed
// as it came.
func TestChunkStreamStamps(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, _ := streamEnv(t, e, chunks, &fakeBee{})
	conn := mustDialStream(t, env, nil)

	ch := testChunk(t, "node stamp")
	wantPut(t, roundTrip(t, conn, putReq(ch.Address().Bytes(), ch.Data(), nil, e.batch.id)), ch.Address().Bytes(), pb.Status_STATUS_OK, "")
	signed := testChunk(t, "client stamp")
	raw := clientStamp(t, e, signed)
	wantPut(t, roundTrip(t, conn, putReq(signed.Address().Bytes(), signed.Data(), raw, nil)), signed.Address().Bytes(), pb.Status_STATUS_OK, "")

	if len(chunks.uploads) != 2 {
		t.Fatalf("%d pushes, want 2", len(chunks.uploads))
	}
	stamp := new(postage.Stamp)
	if err := stamp.UnmarshalBinary(chunks.uploads[0].stamp); err != nil {
		t.Fatal(err)
	}
	if err := stamp.Valid(ch.Address(), e.owner, e.batch.depth, e.batch.bucketDepth, e.batch.immutable); err != nil {
		t.Errorf("node stamp: %v", err)
	}
	if !bytes.Equal(chunks.uploads[1].stamp, raw) {
		t.Errorf("client stamp pushed as %x, want %x", chunks.uploads[1].stamp, raw)
	}
}

// TestChunkStreamRequestErrors checks bee's replies to requests it refuses,
// and to failed downloads and pushes. A failed request doesn't end the
// stream.
func TestChunkStreamRequestErrors(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	ch := testChunk(t, "chunk")
	addr := ch.Address().Bytes()
	otherBatch := bytes.Repeat([]byte{0xcc}, 32)
	badStamp := clientStamp(t, e, testChunk(t, "another chunk"))
	pushErr := func(code node.ChunkErrorCode, err error) error { return &node.ChunkError{Code: code, Err: err} }

	tests := []struct {
		name       string
		connBatch  []byte
		chunks     *fakeChunks
		req        *pb.Request
		wantStatus pb.Status
		wantMsg    string
	}{
		{name: "get, short address", req: getReq(addr[:31], 0), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "invalid chunk address length"},
		{name: "get, zero address", req: getReq(make([]byte, 32), 0), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "chunk address must not be all zeros"},
		{name: "get, not found", req: getReq(addr, 0), wantStatus: pb.Status_STATUS_NOT_FOUND, wantMsg: "chunk not found"},
		{name: "get, no peer", chunks: &fakeChunks{err: topology.ErrNotFound}, req: getReq(addr, 0), wantStatus: pb.Status_STATUS_UNAVAILABLE, wantMsg: "chunk could not be retrieved because no usable peer was available"},
		{name: "get, timeout", chunks: &fakeChunks{err: fmt.Errorf("retrieve: %w", context.DeadlineExceeded)}, req: getReq(addr, 0), wantStatus: pb.Status_STATUS_ERROR, wantMsg: "chunk retrieval timed out"},
		{name: "get, failed", chunks: &fakeChunks{err: errors.New("boom")}, req: getReq(addr, 0), wantStatus: pb.Status_STATUS_ERROR, wantMsg: "read chunk failed"},
		{name: "put, short address", req: putReq(addr[:31], ch.Data(), nil, e.batch.id), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "invalid chunk address length"},
		{name: "put, short data", req: putReq(addr, ch.Data()[:7], nil, e.batch.id), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "insufficient data for chunk"},
		{name: "put, other address", req: putReq(otherBatch, ch.Data(), nil, e.batch.id), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "address does not match chunk data"},
		{name: "put, no batch", req: putReq(addr, ch.Data(), nil, nil), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "missing postage stamp or batch id"},
		{name: "put, short batch", req: putReq(addr, ch.Data(), nil, e.batch.id[:31]), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "invalid batch id"},
		{name: "put, other batch than the connection's", connBatch: e.batch.id, req: putReq(addr, ch.Data(), nil, otherBatch), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "batch id differs from the connection batch"},
		{name: "put, unknown batch", req: putReq(addr, ch.Data(), nil, otherBatch), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "batch with id not found"},
		{name: "put, stamp not a stamp", req: putReq(addr, ch.Data(), []byte{1, 2, 3}, nil), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "invalid postage stamp"},
		{name: "put, stamp for another chunk", req: putReq(addr, ch.Data(), badStamp, nil), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: "invalid postage stamp"},
		{name: "put, push could not sync", chunks: &fakeChunks{uploadErr: pushErr(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync)}, req: putReq(addr, ch.Data(), nil, e.batch.id), wantStatus: pb.Status_STATUS_ERROR, wantMsg: "chunk push failed"},
		{name: "put, batch not synced", chunks: &fakeChunks{uploadErr: pushErr(node.ChunkErrorUnavailable, node.ErrPostageNotSynced)}, req: putReq(addr, ch.Data(), nil, e.batch.id), wantStatus: pb.Status_STATUS_BAD_REQUEST, wantMsg: msgBatchNotUsable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := tc.chunks
			if chunks == nil {
				chunks = &fakeChunks{}
			}
			env, _ := streamEnv(t, e, chunks, &fakeBee{})
			header := http.Header{}
			if tc.connBatch != nil {
				header.Set("Swarm-Postage-Batch-Id", hex.EncodeToString(tc.connBatch))
			}
			conn := mustDialStream(t, env, header)
			resp := roundTrip(t, conn, tc.req)
			if g := tc.req.GetGet(); g != nil {
				wantGet(t, resp, g.Address, tc.wantStatus, nil, tc.wantMsg)
			} else {
				wantPut(t, resp, tc.req.GetPut().Address, tc.wantStatus, tc.wantMsg)
			}
			// The stream carries on.
			wantGet(t, roundTrip(t, conn, getReq(addr[:1], 0)), addr[:1], pb.Status_STATUS_BAD_REQUEST, nil, "invalid chunk address length")
		})
	}
}

// TestChunkStreamTooNewBatch checks bee's reply to an upload with a batch
// too new to use, and its 422 for the same batch on the connection.
func TestChunkStreamTooNewBatch(t *testing.T) {
	b := usableBatch()
	b.blockNumber = 95
	e := newStampingEnv(t, b)
	env, _ := streamEnv(t, e, &fakeChunks{}, &fakeBee{})
	ch := testChunk(t, "chunk")
	conn := mustDialStream(t, env, nil)
	wantPut(t, roundTrip(t, conn, putReq(ch.Address().Bytes(), ch.Data(), nil, b.id)), ch.Address().Bytes(), pb.Status_STATUS_BAD_REQUEST, msgBatchNotUsable)
}

// TestChunkStreamHandshake checks bee's answers to a connection batch it
// won't use, and its origin check.
func TestChunkStreamHandshake(t *testing.T) {
	tooNew := usableBatch()
	tooNew.blockNumber = 95
	broken := usableBatch()
	broken.existsErr = errors.New("batch store down")
	tests := []struct {
		name       string
		batch      testBatch
		header     http.Header
		wantStatus int
		wantBody   string
	}{
		{name: "unknown batch", batch: usableBatch(), header: http.Header{"Swarm-Postage-Batch-Id": {strings.Repeat("cc", 32)}}, wantStatus: http.StatusNotFound, wantBody: `{"code":404,"message":"batch with id not found"}`},
		{name: "batch too new", batch: tooNew, header: http.Header{"Swarm-Postage-Batch-Id": {hex.EncodeToString(tooNew.id)}}, wantStatus: http.StatusUnprocessableEntity, wantBody: `{"code":422,"message":"batch not usable yet or does not exist"}`},
		{name: "batch store fails", batch: broken, header: http.Header{"Swarm-Postage-Batch-Id": {hex.EncodeToString(broken.id)}}, wantStatus: http.StatusInternalServerError, wantBody: `{"code":500,"message":"cannot get batch"}`},
		{name: "other origin", batch: usableBatch(), header: http.Header{"Origin": {"http://elsewhere.example"}}, wantStatus: http.StatusForbidden, wantBody: http.StatusText(http.StatusForbidden)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			bee := &fakeBee{}
			env, _ := streamEnv(t, e, &fakeChunks{}, bee)
			_, resp, err := dialStream(t, env, tc.header)
			if err == nil || resp == nil {
				t.Fatalf("dial: %v, want the handshake refused", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.wantStatus || strings.TrimSpace(string(body)) != tc.wantBody {
				t.Fatalf("got %d %q, want %d %q", resp.StatusCode, body, tc.wantStatus, tc.wantBody)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the handshake answered in-process", bee.method, bee.path)
			}
		})
	}
}

// TestChunkStreamRouting checks which /chunks/stream requests the envelope
// serves itself: a websocket upgrade whose headers parse as bee parses them,
// with downloads cached by default. Bee gets the rest.
func TestChunkStreamRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	upgrade := func(kv ...string) http.Header {
		h := http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}, "Sec-Websocket-Version": {"13"}, "Sec-Websocket-Key": {"dGhlIHNhbXBsZSBub25jZQ=="}}
		for i := 0; i < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
	}
	tests := []struct {
		name, method, query string
		header              http.Header
		noNode              bool
		inProcess           bool
	}{
		{name: "upgrade", header: upgrade(), inProcess: true},
		{name: "connection batch", header: upgrade("Swarm-Postage-Batch-Id", hex.EncodeToString(e.batch.id)), inProcess: true},
		{name: "empty batch", header: upgrade("Swarm-Postage-Batch-Id", ""), inProcess: true},
		{name: "cache on", header: upgrade("Swarm-Cache", "true"), inProcess: true},
		{name: "cache header over query", query: "?cache=false", header: upgrade("Swarm-Cache", "true"), inProcess: true},
		{name: "not an upgrade", header: http.Header{}},
		{name: "head", method: http.MethodHead, header: upgrade()},
		{name: "no node", header: upgrade(), noNode: true},
		{name: "batch not hex", header: upgrade("Swarm-Postage-Batch-Id", "zz")},
		{name: "tag", header: upgrade("Swarm-Tag", "1")},
		{name: "tag query", query: "?swarm-tag=1", header: upgrade()},
		{name: "cache off", header: upgrade("Swarm-Cache", "false")},
		{name: "cache off by query", query: "?cache=false", header: upgrade()},
		{name: "cache malformed", header: upgrade("Swarm-Cache", "x")},
		{name: "cache query malformed", query: "?cache=x", header: upgrade()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bee := &fakeBee{}
			var chunks node.RPCService = &fakeChunks{}
			if tc.noNode {
				chunks = nil
			}
			env, _ := streamEnv(t, e, chunks, bee)
			method := tc.method
			if method == "" {
				method = http.MethodGet
			}
			req, err := http.NewRequestWithContext(t.Context(), method, env+"/chunks/stream"+tc.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header = tc.header
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if tc.inProcess {
				if resp.StatusCode != http.StatusSwitchingProtocols || bee.method != "" {
					t.Fatalf("status %d, bee %q; want 101 in-process", resp.StatusCode, bee.method)
				}
				return
			}
			if bee.method != method || bee.path != "/chunks/stream" {
				t.Fatalf("status %d, bee got %q %q; want %s /chunks/stream", resp.StatusCode, bee.method, bee.path, method)
			}
		})
	}
}

// TestChunkStreamProtocolErrors checks that a message bee can't read ends
// the stream with bee's close frame.
func TestChunkStreamProtocolErrors(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	tests := []struct {
		name string
		mt   int
		msg  []byte
		text string
	}{
		{"text message", websocket.TextMessage, []byte("hi"), "invalid message type"},
		{"not protobuf", websocket.BinaryMessage, []byte{0xff, 0xff, 0xff}, "invalid protobuf request"},
		{"no body", websocket.BinaryMessage, nil, "missing request body"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env, _ := streamEnv(t, e, &fakeChunks{}, &fakeBee{})
			conn := mustDialStream(t, env, nil)
			_ = conn.NetConn().SetDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(tc.mt, tc.msg); err != nil {
				t.Fatal(err)
			}
			_, _, err := conn.ReadMessage()
			var ce *websocket.CloseError
			if !errors.As(err, &ce) || ce.Code != websocket.CloseUnsupportedData || ce.Text != tc.text {
				t.Fatalf("read: %v, want close %d %q", err, websocket.CloseUnsupportedData, tc.text)
			}
		})
	}
}

// TestChunkStreamTooLarge checks that a message over bee's frame limit ends
// the stream.
func TestChunkStreamTooLarge(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	env, _ := streamEnv(t, e, &fakeChunks{}, &fakeBee{})
	conn := mustDialStream(t, env, nil)
	_ = conn.NetConn().SetDeadline(time.Now().Add(5 * time.Second))
	if err := conn.WriteMessage(websocket.BinaryMessage, make([]byte, maxStreamFrameSize+1)); err != nil {
		t.Fatal(err)
	}
	var ce *websocket.CloseError
	if _, _, err := conn.ReadMessage(); !errors.As(err, &ce) || ce.Code != websocket.CloseMessageTooBig {
		t.Fatalf("read: %v, want close %d", err, websocket.CloseMessageTooBig)
	}
}

// beeStream is a bee API that serves /chunks/stream: it answers each get
// with data naming the cache option it got, and records the requests.
type beeStream struct {
	subprotocols []string
	mu           sync.Mutex
	gets         []*pb.GetRequest
	dials        int
}

func (b *beeStream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/chunks/stream" {
		http.NotFound(w, r)
		return
	}
	b.mu.Lock()
	b.dials++
	b.mu.Unlock()
	conn, err := (&websocket.Upgrader{Subprotocols: b.subprotocols}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil || req.GetGet() == nil {
			return
		}
		b.mu.Lock()
		b.gets = append(b.gets, req.GetGet())
		b.mu.Unlock()
		data, _ := getResponse(req.GetGet().Address, pb.Status_STATUS_OK, []byte("from bee "+req.GetGet().Cache.String()), "").Marshal()
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			return
		}
	}
}

// TestChunkStreamRelay checks that a download skipping the cache goes to bee
// on a stream of bee's protocol, opened once, and bee's reply reaches the
// client, while cached downloads stay in-process.
func TestChunkStreamRelay(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	ch := testChunk(t, "local")
	chunks := &fakeChunks{chunks: map[string][]byte{ch.Address().String(): ch.Data()}}
	bee := &beeStream{subprotocols: []string{chunkStreamSubprotocol}}
	env, _ := streamEnv(t, e, chunks, bee)
	conn := mustDialStream(t, env, nil)

	addr := ch.Address().Bytes()
	for range 2 {
		wantGet(t, roundTrip(t, conn, getReq(addr, pb.CacheOption_CACHE_DISABLE)), addr, pb.Status_STATUS_OK, []byte("from bee CACHE_DISABLE"), "")
	}
	wantGet(t, roundTrip(t, conn, getReq(addr, pb.CacheOption_CACHE_DEFAULT)), addr, pb.Status_STATUS_OK, ch.Data(), "")
	bee.mu.Lock()
	defer bee.mu.Unlock()
	if bee.dials != 1 || len(bee.gets) != 2 {
		t.Errorf("bee: %d streams, %d gets; want 1 stream, 2 gets", bee.dials, len(bee.gets))
	}
}

// TestChunkStreamRelayRefused checks that a download skipping the cache gets
// bee's answer for a failed read when bee doesn't speak the protocol, and
// that the stream carries on.
func TestChunkStreamRelayRefused(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	bee := &beeStream{} // selects no subprotocol: an older bee
	env, _ := streamEnv(t, e, &fakeChunks{}, bee)
	conn := mustDialStream(t, env, nil)
	addr := testChunk(t, "x").Address().Bytes()
	wantGet(t, roundTrip(t, conn, getReq(addr, pb.CacheOption_CACHE_DISABLE)), addr, pb.Status_STATUS_ERROR, nil, "read chunk failed")
	wantGet(t, roundTrip(t, conn, getReq(addr, pb.CacheOption_CACHE_DEFAULT)), addr, pb.Status_STATUS_NOT_FOUND, nil, "chunk not found")
}

// TestChunkStreamShutdown checks that a stream ends with bee's close frame
// when the envelope stops, and that a stream opened after that ends at once.
func TestChunkStreamShutdown(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	env, api := streamEnv(t, e, &fakeChunks{}, &fakeBee{})
	conn := mustDialStream(t, env, nil)
	// The stream is up once it answers.
	addr := testChunk(t, "x").Address().Bytes()
	wantGet(t, roundTrip(t, conn, getReq(addr, 0)), addr, pb.Status_STATUS_NOT_FOUND, nil, "chunk not found")

	api.streams.close(5 * time.Second)
	for _, c := range []*websocket.Conn{conn, mustDialStream(t, env, nil)} {
		_ = c.NetConn().SetDeadline(time.Now().Add(5 * time.Second))
		_, _, err := c.ReadMessage()
		var ce *websocket.CloseError
		if !errors.As(err, &ce) || ce.Code != websocket.CloseGoingAway || ce.Text != "node shutting down" {
			t.Fatalf("read: %v, want close %d %q", err, websocket.CloseGoingAway, "node shutting down")
		}
	}
}
