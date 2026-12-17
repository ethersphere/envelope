// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pss"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
)

// selfChunks is a node service whose receipts name the node itself, as for
// a chunk no peer is closer to.
type selfChunks struct {
	*fakeChunks
	overlay swarm.Address
}

func (s selfChunks) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	r, err := s.fakeChunks.Put(ctx, addr, data, stamp)
	if r != nil {
		r.Storer = s.overlay
	}
	return r, err
}

// pssEnv starts the envelope with the node's stamping state and a node
// service, in front of a fake bee. rpc is the service PSS pushes through;
// the uploads' service, if any, waits a long time for peers.
func pssEnv(t *testing.T, st *node.Stamping, rpc node.RPCService, overlay swarm.Address, stabilized ...bool) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	stable := len(stabilized) == 0 || stabilized[0]
	api := &Api{beeURL: beeURL, stamping: st, overlay: overlay, gate: &stampGate{}, stabilized: func() bool { return stable }}
	if rpc != nil {
		api.rpc = rpc
		api.chunks = waitForPeers{RPCService: rpc, delay: time.Hour}
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

func pssPost(t *testing.T, u, batch, body string) tagsResp {
	t.Helper()
	h := map[string]string{}
	if batch != "" {
		h[beeapi.SwarmPostageBatchIdHeader] = batch
	}
	return tagsDo(t, http.MethodPost, u, strings.NewReader(body), h)
}

// TestPSSSendInProcess checks that a PSS send is served as bee's: the
// message is wrapped in a trojan chunk whose address starts with one of the
// targets, stamped with the node's batch and pushed through the node's
// service; the recipient (given, or the topic's key by default) unwraps it;
// bee's 201 "Created".
func TestPSSSendInProcess(t *testing.T) {
	t.Parallel()
	recipient, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	topic := "my-topic"
	for _, tc := range []struct {
		name  string
		query string
		key   *ecdsa.PrivateKey
	}{
		{"recipient", "?recipient=" + hex.EncodeToString(crypto.EncodeSecp256k1PublicKey(&recipient.PublicKey)), recipient},
		{"topic's key", "", crypto.Secp256k1PrivateKeyFromBytes(func() []byte { tp := pss.NewTopic(topic); return tp[:] }())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			env, bee := pssEnv(t, e.stamping, chunks, swarm.RandAddress(t))
			msg := "hello pss"

			r := pssPost(t, env+"/pss/send/"+topic+"/ab,cd"+tc.query, hex.EncodeToString(e.batch.id), msg)
			if r.status != http.StatusCreated || !strings.Contains(string(r.body), `"Created"`) {
				t.Fatalf("send: %d %s, want 201 Created", r.status, r.body)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s", bee.method, bee.path)
			}
			if len(chunks.uploads) != 1 {
				t.Fatalf("node got %d chunks, want 1", len(chunks.uploads))
			}
			up := chunks.uploads[0]
			if p := up.addr.Bytes()[0]; p != 0xab && p != 0xcd {
				t.Fatalf("chunk %s starts with no target", up.addr)
			}
			e.checkStamp(t, up, up.addr)
			gotTopic, gotMsg, err := pss.Unwrap(t.Context(), tc.key, swarm.NewChunk(up.addr, up.data), []pss.Topic{pss.NewTopic(topic)})
			if err != nil {
				t.Fatalf("unwrap: %v", err)
			}
			if gotTopic != pss.NewTopic(topic) || string(gotMsg) != msg {
				t.Fatalf("unwrapped %x %q, want %x %q", gotTopic, gotMsg, pss.NewTopic(topic), msg)
			}
			// Unwrap falls back to the topic's key: a message for a
			// recipient must not open with another key.
			if tc.query != "" {
				other, _ := crypto.GenerateSecp256k1Key()
				if _, _, err := pss.Unwrap(t.Context(), other, swarm.NewChunk(up.addr, up.data), []pss.Topic{pss.NewTopic(topic)}); err == nil {
					t.Fatal("the message opens without the recipient's key")
				}
			}
		})
	}
}

// TestPSSSendErrors checks bee's answers to sends that reach its PSS code:
// a batch the node has no issuer for or can't use yet (400), a full bucket
// (402), a message too long to wrap, a push that fails, a node in its
// startup warmup (nothing pushed) and a node that is itself the closest to
// the message (500); none waits for peers.
func TestPSSSendErrors(t *testing.T) {
	t.Parallel()
	unknown := strings.Repeat("ee", 32)
	tooNew := usableBatch()
	tooNew.blockNumber = 95
	overlay := swarm.RandAddress(t)
	for _, tc := range []struct {
		name   string
		batch  testBatch
		id     string // batch ID to send; "" is the env's batch
		rpc    func(*fakeChunks) node.RPCService
		warmup bool // the node is still in its startup warmup
		body   string
		status int
		msg    string
	}{
		{name: "unknown batch", batch: usableBatch(), id: unknown, status: http.StatusBadRequest, msg: "batch not found"},
		{name: "batch too new", batch: tooNew, status: http.StatusBadRequest, msg: "batch not usable yet"},
		{name: "message too long", batch: usableBatch(), body: strings.Repeat("x", pss.MaxPayloadSize+1), status: http.StatusInternalServerError, msg: msgPSSSendFailed},
		{name: "push fails", batch: usableBatch(), rpc: func(c *fakeChunks) node.RPCService {
			c.uploadErr = errors.New("push")
			return c
		}, status: http.StatusInternalServerError, msg: msgPSSSendFailed},
		{name: "no peers", batch: usableBatch(), rpc: func(c *fakeChunks) node.RPCService {
			c.uploadErr = &node.ChunkError{Code: node.ChunkErrorUnavailable, Err: topology.ErrNotFound}
			return c
		}, status: http.StatusInternalServerError, msg: msgPSSSendFailed},
		{name: "warmup", batch: usableBatch(), warmup: true, status: http.StatusInternalServerError, msg: msgPSSSendFailed},
		{name: "node is the closest", batch: usableBatch(), rpc: func(c *fakeChunks) node.RPCService {
			return selfChunks{fakeChunks: c, overlay: overlay}
		}, status: http.StatusInternalServerError, msg: msgPSSSendFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{}
			var rpc node.RPCService = chunks
			if tc.rpc != nil {
				rpc = tc.rpc(chunks)
			}
			env, bee := pssEnv(t, e.stamping, rpc, overlay, !tc.warmup)
			id := tc.id
			if id == "" {
				id = hex.EncodeToString(e.batch.id)
			}
			body := tc.body
			if body == "" {
				body = "msg"
			}
			r := pssPost(t, env+"/pss/send/topic/ab", id, body)
			checkJSONError(t, r.status, r.body, tc.status, tc.msg)
			if bee.method != "" {
				t.Fatalf("bee got %s %s", bee.method, bee.path)
			}
			if tc.warmup && len(chunks.uploads) != 0 {
				t.Fatalf("pushed %d chunks during the warmup", len(chunks.uploads))
			}
		})
	}
}

// TestPSSSendBatchFull checks bee's 402 once the batch's buckets are full.
func TestPSSSendBatchFull(t *testing.T) {
	t.Parallel()
	b := usableBatch()
	// Two buckets of two slots each: at most four stamps.
	b.depth, b.bucketDepth, b.immutable = 2, 1, true
	e := newStampingEnv(t, b)
	env, _ := pssEnv(t, e.stamping, &fakeChunks{}, swarm.RandAddress(t))
	id := hex.EncodeToString(b.id)
	for i := range 5 {
		r := pssPost(t, env+"/pss/send/topic/ab", id, fmt.Sprint("msg ", i))
		if r.status == http.StatusCreated {
			continue
		}
		checkJSONError(t, r.status, r.body, http.StatusPaymentRequired, msgBatchOverissued)
		return
	}
	t.Fatal("five sends on four stamp slots all answered 201")
}

// TestPSSSendForwarded checks that bee gets the sends it answers itself:
// its 400s (no batch, a batch ID or target that isn't hex, a target too long
// or empty, a recipient that isn't a key), a batch ID of another length, a
// body over its limit, a path with escapes, other methods, and every send
// without the node's stamping state.
func TestPSSSendForwarded(t *testing.T) {
	t.Parallel()
	e := newStampingEnv(t, usableBatch())
	id := hex.EncodeToString(e.batch.id)
	type req struct {
		method, path, batch, body string
	}
	refused := []req{
		{http.MethodPost, "/pss/send/t/ab", "", "m"},
		{http.MethodPost, "/pss/send/t/ab", "xyz", "m"},
		{http.MethodPost, "/pss/send/t/ab", "abcd", "m"},
		{http.MethodPost, "/pss/send/t/xyz", id, "m"},
		{http.MethodPost, "/pss/send/t/abcdef01", id, "m"},
		{http.MethodPost, "/pss/send/t/ab,", id, "m"},
		{http.MethodPost, "/pss/send/t/ab?recipient=xyz", id, "m"},
		{http.MethodPost, "/pss/send/t/ab?recipient=", id, "m"},
		{http.MethodPost, "/pss/send/a%2Fb/ab", id, "m"},
		{http.MethodPost, "/pss/send/t/ab", id, strings.Repeat("x", pssBodyLimit+1)},
		{http.MethodPut, "/pss/send/t/ab", id, "m"},
	}
	for _, tc := range []struct {
		name string
		st   *node.Stamping
		reqs []req
	}{
		{"with stamping", e.stamping, refused},
		{"without", nil, append(refused, req{http.MethodPost, "/pss/send/t/ab", id, "m"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env, bee := pssEnv(t, tc.st, &fakeChunks{}, swarm.RandAddress(t))
			for _, q := range tc.reqs {
				bee.method = ""
				h := map[string]string{}
				if q.batch != "" {
					h[beeapi.SwarmPostageBatchIdHeader] = q.batch
				}
				r := tagsDo(t, q.method, env+q.path, bytes.NewReader([]byte(q.body)), h)
				if r.header.Get("X-From-Bee") != "yes" || bee.method != q.method {
					t.Fatalf("%s %s (batch %q): bee got %q, want it forwarded", q.method, q.path, q.batch, bee.method)
				}
			}
		})
	}
}

// TestPSSSendStampGateClosed checks that a send once the envelope stops
// stamping (its shutdown) fails with bee's 500, and nothing is pushed.
func TestPSSSendStampGateClosed(t *testing.T) {
	t.Parallel()
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	gate := &stampGate{}
	gate.close()
	beeSrv := httptest.NewServer(&fakeBee{})
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: e.stamping, rpc: chunks, chunks: chunks, overlay: swarm.RandAddress(t), gate: gate, stabilized: func() bool { return true }}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)

	r := pssPost(t, env.URL+"/pss/send/topic/ab", hex.EncodeToString(e.batch.id), "msg")
	checkJSONError(t, r.status, r.body, http.StatusInternalServerError, msgPSSSendFailed)
	if len(chunks.uploads) != 0 {
		t.Fatalf("pushed %d chunks after the gate closed", len(chunks.uploads))
	}
}
