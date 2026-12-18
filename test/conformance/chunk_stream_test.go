// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"bytes"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
)

// streamSubprotocol is bee's chunk stream protocol.
const streamSubprotocol = "bee-chunk-stream-v1"

// dialChunkStream opens a chunk stream on base with header, offering bee's
// protocol, which the node must select.
func dialChunkStream(t *testing.T, base *url.URL, header http.Header) *websocket.Conn {
	t.Helper()
	recordCoverage(t, http.MethodGet, "/chunks/stream")
	u := *base
	u.Scheme = "ws"
	u.Path = "/chunks/stream"
	d := websocket.Dialer{Subprotocols: []string{streamSubprotocol}, HandshakeTimeout: 10 * time.Second}
	conn, resp, err := d.DialContext(t.Context(), u.String(), header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("dial /chunks/stream: %v (status %d)", err, status)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if conn.Subprotocol() != streamSubprotocol {
		t.Fatalf("subprotocol %q, want %q", conn.Subprotocol(), streamSubprotocol)
	}
	return conn
}

// streamRoundTrip sends req and returns the reply.
func streamRoundTrip(t *testing.T, conn *websocket.Conn, req *pb.Request) *pb.Response {
	t.Helper()
	data, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.NetConn().SetDeadline(time.Now().Add(2 * time.Minute))
	if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	resp := &pb.Response{}
	if err := resp.Unmarshal(msg); err != nil {
		t.Fatalf("reply: %v", err)
	}
	return resp
}

// TestChunkStream checks /chunks/stream: a chunk uploaded on a stream with a
// connection batch, which the node stamps and pushes, reads back on the
// stream, also skipping the cache. The node must be able to push (see
// canPush) and own BEE_BATCH_ID.
func TestChunkStream(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	canPush(t, base.String())

	conn := dialChunkStream(t, base, http.Header{"Swarm-Postage-Batch-Id": {b}})
	ch, err := cac.New([]byte("conformance chunk stream " + base.Host + time.Now().String()))
	if err != nil {
		t.Fatal(err)
	}
	addr := ch.Address().Bytes()

	put := streamRoundTrip(t, conn, &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{Address: addr, Data: ch.Data()}}}).GetPut()
	if put == nil || !bytes.Equal(put.Address, addr) || put.Status != pb.Status_STATUS_OK {
		t.Fatalf("put reply %v, want STATUS_OK for %x", put, addr)
	}
	streamGets(t, conn, ch)
}

// streamGets checks that ch reads back on conn, cached and not.
func streamGets(t *testing.T, conn *websocket.Conn, ch swarm.Chunk) {
	t.Helper()
	addr := ch.Address().Bytes()
	for _, cache := range []pb.CacheOption{pb.CacheOption_CACHE_DEFAULT, pb.CacheOption_CACHE_DISABLE, pb.CacheOption_CACHE_ENABLE} {
		get := streamRoundTrip(t, conn, &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{Address: addr, Cache: cache}}}).GetGet()
		if get == nil || !bytes.Equal(get.Address, addr) || get.Status != pb.Status_STATUS_OK || !bytes.Equal(get.Data, ch.Data()) {
			t.Fatalf("get reply (%v) %v, want STATUS_OK with the chunk", cache, get)
		}
	}
}

// TestChunkStreamRequests checks the stream without pushing: a chunk the
// node stored (a deferred POST /bytes) reads back on the stream, cached and
// not, and bee's replies to requests it refuses come without ending the
// stream. It needs BEE_BATCH_ID.
func TestChunkStreamRequests(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	payload := "conformance chunk stream, stored " + base.Host + time.Now().String()
	ref, _ := upload(t, base.String(), "/bytes", nil, payload)
	ch, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if ch.Address().String() != ref {
		t.Fatalf("POST /bytes: reference %s, want the chunk's %s", ref, ch.Address())
	}
	addr := ch.Address().Bytes()

	conn := dialChunkStream(t, base, http.Header{"Swarm-Postage-Batch-Id": {b}})
	streamGets(t, conn, ch)

	refused := []struct {
		name string
		req  *pb.Request
		msg  string
		get  bool
	}{
		{"get, short address", &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{Address: addr[:31]}}}, "invalid chunk address length", true},
		{"get, zero address", &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{Address: make([]byte, swarm.HashSize)}}}, "chunk address must not be all zeros", true},
		{"put, other address", &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{Address: bytes.Repeat([]byte{1}, swarm.HashSize), Data: ch.Data()}}}, "address does not match chunk data", false},
		{"put, other batch", &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{Address: addr, Data: ch.Data(), BatchId: bytes.Repeat([]byte{0xcc}, swarm.HashSize)}}}, "batch id differs from the connection batch", false},
		{"put, stamp not a stamp", &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{Address: addr, Data: ch.Data(), Stamp: []byte{1, 2, 3}}}}, "invalid postage stamp", false},
	}
	for _, tc := range refused {
		resp := streamRoundTrip(t, conn, tc.req)
		var status pb.Status
		var msg string
		if tc.get {
			status, msg = resp.GetGet().GetStatus(), resp.GetGet().GetError()
		} else {
			status, msg = resp.GetPut().GetStatus(), resp.GetPut().GetError()
		}
		if status != pb.Status_STATUS_BAD_REQUEST || msg != tc.msg {
			t.Errorf("%s: %v %q, want STATUS_BAD_REQUEST %q", tc.name, status, msg, tc.msg)
		}
	}
}

// TestChunkStreamRefused checks bee's answers to stream handshakes it
// refuses: not an upgrade, a Swarm-Tag, and a connection batch it doesn't
// know.
func TestChunkStreamRefused(t *testing.T) {
	t.Parallel()
	base := target(t)
	upgrade := map[string]string{"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}
	with := func(kv ...string) map[string]string {
		h := map[string]string{}
		for k, v := range upgrade {
			h[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			h[kv[i]] = kv[i+1]
		}
		return h
	}
	tests := []struct {
		name   string
		header map[string]string
		status int
		body   string
	}{
		{"not an upgrade", nil, http.StatusBadRequest, `{"code":400,"message":"not a websocket upgrade request"}`},
		{"tag", with("Swarm-Tag", "1"), http.StatusBadRequest, `{"code":400,"message":"swarm-tag is not supported on the chunk stream"}`},
		{"unknown batch", with("Swarm-Postage-Batch-Id", strings.Repeat("cc", swarm.HashSize)), http.StatusNotFound, `{"code":404,"message":"batch with id not found"}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: "/chunks/stream", header: tc.header})
			if resp.status != tc.status || strings.TrimSpace(resp.body) != tc.body {
				t.Fatalf("status %d, body %q; want %d %s", resp.status, resp.body, tc.status, tc.body)
			}
		})
	}
}
