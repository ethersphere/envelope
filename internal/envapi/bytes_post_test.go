// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/joiner"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// postBytes posts body to POST /bytes (or another path) with the headers.
func postBytes(t *testing.T, url string, body []byte, header map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

// directUpload returns the headers of a direct POST /bytes with the batch.
func directUpload(batchID []byte, extra ...string) map[string]string {
	h := map[string]string{
		"Swarm-Postage-Batch-Id": hex.EncodeToString(batchID),
		"Swarm-Deferred-Upload":  "false",
	}
	for i := 0; i+1 < len(extra); i += 2 {
		h[extra[i]] = extra[i+1]
	}
	return h
}

// chunkCollector is a storage.Putter that keeps what bee's pipeline writes.
type chunkCollector struct {
	mu     sync.Mutex
	chunks map[string][]byte
}

func (c *chunkCollector) Put(_ context.Context, ch swarm.Chunk) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chunks == nil {
		c.chunks = map[string][]byte{}
	}
	c.chunks[ch.Address().String()] = ch.Data()
	return nil
}

// splitOffline splits data with bee's pipeline, without the envelope, and
// returns the reference and the chunks.
func splitOffline(t *testing.T, data []byte, encrypt bool, rLevel redundancy.Level) (swarm.Address, map[string][]byte) {
	t.Helper()
	c := &chunkCollector{}
	ref, err := builder.FeedPipeline(t.Context(), builder.NewPipelineBuilder(t.Context(), c, encrypt, rLevel), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return ref, c.chunks
}

// TestBytesPostInProcess checks that a direct POST /bytes with a batch ID,
// from no data up to two levels of chunks, is split with bee's pipeline, every
// chunk stamped with the node's batch and pushed through the node service,
// and answered with the reference bee gives: the data joins back from the
// pushed chunks.
func TestBytesPostInProcess(t *testing.T) {
	sizes := []int{0, 1, swarm.ChunkSize, swarm.ChunkSize + 1, swarm.ChunkSize*swarm.Branches + 1}
	levels := []struct {
		header string // "" sends none: bee's default, MEDIUM
		level  redundancy.Level
	}{{"", redundancy.DefaultUploadLevel}, {"0", redundancy.NONE}, {"4", redundancy.PARANOID}}

	for _, size := range sizes {
		for _, encrypt := range []bool{false, true} {
			for _, rl := range levels {
				t.Run(fmt.Sprintf("size=%d/encrypt=%t/level=%q", size, encrypt, rl.header), func(t *testing.T) {
					e := newStampingEnv(t, usableBatch())
					chunks := &fakeChunks{}
					env, bee := stampEnv(t, chunks, e.stamping)

					data := make([]byte, size)
					_, _ = rand.Read(data)
					header := directUpload(e.batch.id, "Swarm-Encrypt", fmt.Sprint(encrypt))
					if rl.header != "" {
						header["Swarm-Redundancy-Level"] = rl.header
					}
					status, respHeader, body := postBytes(t, env+"/bytes", data, header)
					var got struct {
						Reference swarm.Address `json:"reference"`
					}
					if status != http.StatusCreated || json.Unmarshal(body, &got) != nil {
						t.Fatalf("got %d %s, want 201 with a reference", status, body)
					}
					if bee.method != "" {
						t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
					}
					if v := respHeader.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
						t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
					}

					wantRef, wantChunks := splitOffline(t, data, encrypt, rl.level)
					if encrypt {
						// Encryption keys are random: compare sizes, and join below.
						if len(got.Reference.Bytes()) != 2*swarm.HashSize {
							t.Fatalf("reference %s has %d bytes, want an encrypted one", got.Reference, len(got.Reference.Bytes()))
						}
						if len(chunks.uploads) != len(wantChunks) {
							t.Fatalf("node got %d chunks, want %d", len(chunks.uploads), len(wantChunks))
						}
					} else {
						if !got.Reference.Equal(wantRef) {
							t.Fatalf("reference %s, want %s", got.Reference, wantRef)
						}
						if len(chunks.uploads) != len(wantChunks) {
							t.Fatalf("node got %d chunks, want %d", len(chunks.uploads), len(wantChunks))
						}
						for _, up := range chunks.uploads {
							if want, ok := wantChunks[up.addr.String()]; !ok || !bytes.Equal(up.data, want) {
								t.Fatalf("node got chunk %s that bee's pipeline doesn't make", up.addr)
							}
						}
					}

					// Every chunk has a valid stamp of the batch, each with its own
					// bucket slot.
					chunks.chunks = map[string][]byte{}
					slots := map[string]bool{}
					for _, up := range chunks.uploads {
						stamp := e.checkStamp(t, up, up.addr)
						if slots[string(stamp.Index())] {
							t.Fatalf("stamp index %x used twice", stamp.Index())
						}
						slots[string(stamp.Index())] = true
						chunks.chunks[up.addr.String()] = up.data
					}

					reader, n, err := joiner.New(t.Context(), rpcChunkGetter{rpc: chunks}, discardPutter{}, got.Reference, rl.level)
					if err != nil {
						t.Fatalf("join: %v", err)
					}
					joined, err := io.ReadAll(reader)
					if err != nil || n != int64(size) || !bytes.Equal(joined, data) {
						t.Fatalf("joined %d bytes (%v), want the %d uploaded", len(joined), err, size)
					}
				})
			}
		}
	}
}

// TestBytesPostV1 checks that POST /v1/bytes is served in-process too.
func TestBytesPostV1(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, bee := stampEnv(t, chunks, e.stamping)
	status, _, body := postBytes(t, env+"/v1/bytes", []byte("v1"), directUpload(e.batch.id))
	if status != http.StatusCreated || bee.method != "" || len(chunks.uploads) == 0 {
		t.Fatalf("got %d %s, bee %q, %d pushes; want 201 served in-process", status, body, bee.method, len(chunks.uploads))
	}
}

// TestBytesPostRepeatedContent checks that a direct POST /bytes of data with
// repeated 4 KB blocks pushes each distinct chunk once: every copy of a
// chunk is stamped with the same index and a later timestamp, and a storer
// refuses a stamp older than the one it holds.
func TestBytesPostRepeatedContent(t *testing.T) {
	block := make([]byte, swarm.ChunkSize)
	_, _ = rand.Read(block)
	data := append(make([]byte, 16*swarm.ChunkSize), bytes.Repeat(block, 40)...)
	data = append(data, block[:1000]...)

	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, bee := stampEnv(t, chunks, e.stamping)
	status, _, body := postBytes(t, env+"/bytes", data, directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"))
	var got struct {
		Reference swarm.Address `json:"reference"`
	}
	if status != http.StatusCreated || json.Unmarshal(body, &got) != nil || bee.method != "" {
		t.Fatalf("got %d %s, bee %q; want 201 served in-process", status, body, bee.method)
	}
	wantRef, wantChunks := splitOffline(t, data, false, redundancy.NONE)
	if !got.Reference.Equal(wantRef) {
		t.Fatalf("reference %s, want %s", got.Reference, wantRef)
	}
	pushes := map[string]int{}
	for _, up := range chunks.uploads {
		pushes[up.addr.String()]++
		e.checkStamp(t, up, up.addr)
	}
	if len(pushes) != len(wantChunks) {
		t.Fatalf("pushed %d distinct chunks, want %d", len(pushes), len(wantChunks))
	}
	for a, n := range pushes {
		if n != 1 {
			t.Fatalf("chunk %s pushed %d times, want once", a, n)
		}
	}

	chunks.chunks = map[string][]byte{}
	for _, up := range chunks.uploads {
		chunks.chunks[up.addr.String()] = up.data
	}
	reader, _, err := joiner.New(t.Context(), rpcChunkGetter{rpc: chunks}, discardPutter{}, got.Reference, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if joined, err := io.ReadAll(reader); err != nil || !bytes.Equal(joined, data) {
		t.Fatalf("joined %d bytes (%v), want the %d uploaded", len(joined), err, len(data))
	}
}

// TestBytesPostRouting checks which POST /bytes requests the envelope serves
// itself and which go to bee: only direct uploads with a batch ID, no pinning
// and no ACT, whose headers all parse as bee parses them.
func TestBytesPostRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	batch := hex.EncodeToString(e.batch.id)

	tests := []struct {
		name      string
		header    map[string]string
		noNode    bool // no node service
		noStamp   bool // no stamping state
		inProcess bool
	}{
		{name: "direct", header: directUpload(e.batch.id), inProcess: true},
		{name: "pin false", header: directUpload(e.batch.id, "Swarm-Pin", "false"), inProcess: true},
		{name: "act false", header: directUpload(e.batch.id, "Swarm-Act", "0"), inProcess: true},
		{name: "tag ignored", header: directUpload(e.batch.id, "Swarm-Tag", "7"), inProcess: true},
		{name: "history address ignored", header: directUpload(e.batch.id, "Swarm-Act-History-Address", strings.Repeat("ab", 32)), inProcess: true},
		{name: "encrypt", header: directUpload(e.batch.id, "Swarm-Encrypt", "true"), inProcess: true},
		{name: "level 0", header: directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"), inProcess: true},
		{name: "deferred by default", header: map[string]string{"Swarm-Postage-Batch-Id": batch}},
		{name: "deferred", header: directUpload(e.batch.id, "Swarm-Deferred-Upload", "true")},
		{name: "deferred malformed", header: directUpload(e.batch.id, "Swarm-Deferred-Upload", "nope")},
		{name: "deferred empty", header: directUpload(e.batch.id, "Swarm-Deferred-Upload", "")},
		{name: "pinned", header: directUpload(e.batch.id, "Swarm-Pin", "true")},
		{name: "pin malformed", header: directUpload(e.batch.id, "Swarm-Pin", "yes")},
		{name: "act", header: directUpload(e.batch.id, "Swarm-Act", "true")},
		{name: "act malformed", header: directUpload(e.batch.id, "Swarm-Act", "x")},
		{name: "encrypt malformed", header: directUpload(e.batch.id, "Swarm-Encrypt", "x")},
		{name: "tag malformed", header: directUpload(e.batch.id, "Swarm-Tag", "-1")},
		{name: "history address malformed", header: directUpload(e.batch.id, "Swarm-Act-History-Address", "zz")},
		{name: "level too high", header: directUpload(e.batch.id, "Swarm-Redundancy-Level", "5")},
		{name: "level malformed", header: directUpload(e.batch.id, "Swarm-Redundancy-Level", "x")},
		{name: "no batch", header: map[string]string{"Swarm-Deferred-Upload": "false"}},
		{name: "batch not hex", header: map[string]string{"Swarm-Postage-Batch-Id": "zz", "Swarm-Deferred-Upload": "false"}},
		{name: "batch empty", header: map[string]string{"Swarm-Postage-Batch-Id": "", "Swarm-Deferred-Upload": "false"}},
		{name: "no node", header: directUpload(e.batch.id), noNode: true},
		{name: "no stamping state", header: directUpload(e.batch.id), noStamp: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			if tc.noNode {
				chunks = nil
			}
			st := e.stamping
			if tc.noStamp {
				st = nil
			}
			env, bee := stampEnv(t, chunks, st)
			status, _, body := postBytes(t, env+"/bytes", []byte("routing"), tc.header)
			if tc.inProcess {
				if status != http.StatusCreated || bee.method != "" {
					t.Fatalf("got %d %s, bee %q; want 201 served in-process", status, body, bee.method)
				}
				return
			}
			if bee.method != http.MethodPost || bee.path != "/bytes" || bee.body != "routing" {
				t.Fatalf("bee got %q %q %q, want the request as it came", bee.method, bee.path, bee.body)
			}
			if chunks != nil && len(chunks.uploads) != 0 {
				t.Fatalf("node got %d pushes for a request bee serves", len(chunks.uploads))
			}
		})
	}
}

// TestBytesPostErrors checks that a POST /bytes the envelope serves fails
// with the status and message bee gives for the same failure.
func TestBytesPostErrors(t *testing.T) {
	unknown := bytes.Repeat([]byte{0xcc}, 32)
	data := make([]byte, 5*swarm.ChunkSize) // 5 data chunks and a root
	_, _ = rand.Read(data)
	pushErr := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Code: code, Err: err}
	}

	tests := []struct {
		name       string
		batch      testBatch
		batchID    []byte // defaults to the batch's ID
		uploadErr  error
		wantStatus int
		wantMsg    string
		wantPushes bool
	}{
		{name: "batch unknown", batch: usableBatch(), batchID: unknown, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch not on chain", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "batch lookup", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, existsErr: errors.New("store down")}, wantStatus: http.StatusBadRequest, wantMsg: http.StatusText(http.StatusBadRequest)},
		{
			name:       "batch overissued",
			batch:      testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true},
			wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued", wantPushes: true,
		},
		{name: "could not sync", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), wantStatus: http.StatusInternalServerError, wantMsg: "could not sync chunk", wantPushes: true},
		{name: "batch unusable at the push", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInvalid, postage.ErrNotUsable), wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable, wantPushes: true},
		{name: "batch gone at the push", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInvalid, storage.ErrNotFound), wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable, wantPushes: true},
		{name: "stamp refused", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInvalid, postage.ErrOwnerMismatch), wantStatus: http.StatusInternalServerError, wantMsg: "done split failed", wantPushes: true},
		{name: "push failed", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInternal, errors.New("boom")), wantStatus: http.StatusInternalServerError, wantMsg: "done split failed", wantPushes: true},
		{name: "unavailable", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorUnavailable, context.DeadlineExceeded), wantStatus: http.StatusInternalServerError, wantMsg: "done split failed", wantPushes: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{uploadErr: tc.uploadErr}
			env, bee := stampEnv(t, chunks, e.stamping)
			id := tc.batchID
			if id == nil {
				id = e.batch.id
			}
			status, _, body := postBytes(t, env+"/bytes", data, directUpload(id))
			var got struct {
				Message string `json:"message"`
				Code    int    `json:"code"`
			}
			if err := json.Unmarshal(body, &got); err != nil || status != tc.wantStatus || got.Code != tc.wantStatus || got.Message != tc.wantMsg {
				t.Fatalf("got %d %s, want %d %q", status, body, tc.wantStatus, tc.wantMsg)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
			}
			if pushed := len(chunks.uploads) > 0; pushed != tc.wantPushes {
				t.Fatalf("node got %d pushes, want pushes: %t", len(chunks.uploads), tc.wantPushes)
			}
		})
	}
}

// slowChunks is a node service whose pushes take a while, and that counts
// the pushes that are over.
type slowChunks struct {
	fakeChunks
	running, maxRunning, done atomic.Int64
}

func (s *slowChunks) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	n := s.running.Add(1)
	for {
		m := s.maxRunning.Load()
		if n <= m || s.maxRunning.CompareAndSwap(m, n) {
			break
		}
	}
	defer s.running.Add(-1)
	time.Sleep(200 * time.Millisecond)
	defer s.done.Add(1)
	return s.fakeChunks.Put(ctx, addr, data, stamp)
}

// TestBytesPostWaitsForPushes checks that POST /bytes answers only when every
// chunk is pushed, and pushes several at a time, at most as many as bee's
// pusher does.
func TestBytesPostWaitsForPushes(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &slowChunks{}
	beeSrv := httptest.NewServer(&fakeBee{})
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	envSrv := httptest.NewServer((&Api{beeURL: beeURL, chunks: chunks, stamping: e.stamping}).newRouter())
	t.Cleanup(envSrv.Close)
	env := envSrv.URL

	// More chunks than bee's pusher pushes at once.
	data := make([]byte, 300*swarm.ChunkSize)
	_, _ = rand.Read(data)
	_, want := splitOffline(t, data, false, redundancy.NONE)
	status, _, body := postBytes(t, env+"/bytes", data, directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"))
	if status != http.StatusCreated {
		t.Fatalf("got %d %s, want 201", status, body)
	}
	if done, pushed := chunks.done.Load(), int64(len(chunks.uploads)); done != pushed || done != int64(len(want)) {
		t.Fatalf("%d of %d pushes over at the answer, want all %d", done, pushed, len(want))
	}
	if m := chunks.maxRunning.Load(); m < 2 || m > pusher.ConcurrentPushes {
		t.Fatalf("%d pushes at once, want between 2 and %d", m, pusher.ConcurrentPushes)
	}
}

// heldChunks is a node service that holds every push until released. It
// counts the pushes it holds: goroutines an upload spent on pushes.
type heldChunks struct {
	fakeChunks
	release chan struct{}
	held    atomic.Int64
}

func (c *heldChunks) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	c.held.Add(1)
	defer c.held.Add(-1)
	<-c.release
	return c.fakeChunks.Put(ctx, addr, data, stamp)
}

// TestBytesPostSharesPushLimit checks that uploads running at once share
// one push limit, as bee's direct uploads share the node's: with every push
// held, the envelope has at most pusher.ConcurrentPushes pushes, and the
// uploads wait in their splitters instead of starting goroutines for the
// chunks that have no slot yet.
func TestBytesPostSharesPushLimit(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &heldChunks{release: make(chan struct{})}
	beeSrv := httptest.NewServer(&fakeBee{})
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	envSrv := httptest.NewServer((&Api{beeURL: beeURL, chunks: chunks, stamping: e.stamping}).newRouter())
	t.Cleanup(envSrv.Close)

	const uploads = 3
	// Each upload alone has more chunks than the limit.
	const chunksEach = 2 * pusher.ConcurrentPushes
	base := runtime.NumGoroutine()
	var wg sync.WaitGroup
	statuses := make([]int, uploads)
	for i := range uploads {
		wg.Go(func() {
			data := make([]byte, chunksEach*swarm.ChunkSize)
			_, _ = rand.Read(data)
			statuses[i], _, _ = postBytes(t, envSrv.URL+"/bytes", data, directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"))
		})
	}

	// Wait until the uploads are stuck: the held pushes and the goroutines
	// stop changing.
	var held, goroutines int64
	for stable, deadline := 0, time.Now().Add(10*time.Second); stable < 20 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		h, g := chunks.held.Load(), int64(runtime.NumGoroutine())
		if h == held && g == goroutines {
			stable++
		} else {
			stable, held, goroutines = 0, h, g
		}
	}
	close(chunks.release)
	wg.Wait()

	for i, status := range statuses {
		if status != http.StatusCreated {
			t.Fatalf("upload %d: got %d, want 201", i, status)
		}
	}
	if held != pusher.ConcurrentPushes {
		t.Fatalf("%d pushes held over %d uploads, want the limit, %d", held, uploads, pusher.ConcurrentPushes)
	}
	// Each upload has a few dozen goroutines of its own (HTTP, splitter).
	// Goroutines started ahead of their slot would add the chunks that
	// wait, about uploads*chunksEach-ConcurrentPushes.
	if extra, most := goroutines-int64(base), int64(pusher.ConcurrentPushes+100*uploads); extra > most {
		t.Fatalf("%d goroutines over the start while stuck, want at most %d", extra, most)
	}
}

// failWhenFull is a node service whose first push fails once every push
// slot is taken; the others wait for the upload to stop them.
type failWhenFull struct {
	fakeChunks
	running atomic.Int64
	first   atomic.Bool
}

func (f *failWhenFull) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	f.running.Add(1)
	if f.first.CompareAndSwap(false, true) {
		for f.running.Load() < pusher.ConcurrentPushes {
			time.Sleep(time.Millisecond)
		}
		// Chunks are waiting for a slot now.
		time.Sleep(50 * time.Millisecond)
		return nil, &node.ChunkError{Code: node.ChunkErrorInternal, Err: errors.New("boom")}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestBytesPostFailsWithPushWhileWaiting checks that a push failing while
// other chunks wait for a push slot gives the failed push's answer, as bee
// does, not a split failure from a chunk that gave up waiting.
func TestBytesPostFailsWithPushWhileWaiting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	beeSrv := httptest.NewServer(&fakeBee{})
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	envSrv := httptest.NewServer((&Api{beeURL: beeURL, chunks: &failWhenFull{}, stamping: e.stamping}).newRouter())
	t.Cleanup(envSrv.Close)
	env := envSrv.URL
	data := make([]byte, 2*pusher.ConcurrentPushes*swarm.ChunkSize)
	_, _ = rand.Read(data)
	status, _, body := postBytes(t, env+"/bytes", data, directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"))
	var got struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &got); err != nil || status != http.StatusInternalServerError || got.Message != "done split failed" {
		t.Fatalf("got %d %s, want 500 %q", status, body, "done split failed")
	}
}

// TestBytesPostSavesIssuer checks that the batch's counters are saved when
// the upload ends, whether the pushes went through or not, as bee saves them
// when its upload session ends.
func TestBytesPostSavesIssuer(t *testing.T) {
	for _, uploadErr := range []error{nil, &node.ChunkError{Code: node.ChunkErrorInternal, Err: errors.New("boom")}} {
		t.Run(fmt.Sprint(uploadErr), func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{uploadErr: uploadErr}
			env, _ := stampEnv(t, chunks, e.stamping)
			data := make([]byte, 3*swarm.ChunkSize)
			_, _ = rand.Read(data)
			if status, _, body := postBytes(t, env+"/bytes", data, directUpload(e.batch.id)); (status == http.StatusCreated) != (uploadErr == nil) {
				t.Fatalf("got %d %s", status, body)
			}
			if n := savedStamps(t, e); n == 0 || int(n) != len(chunks.uploads) {
				t.Fatalf("saved issuer has %d stamps, want the %d pushed", n, len(chunks.uploads))
			}
		})
	}
}

// pushFailMarker starts the payload of every data chunk whose push
// failOrHold fails.
var pushFailMarker = []byte("failpush")

// failOrHold is a node service for two uploads at once. Pushes of chunks
// whose payload starts with pushFailMarker wait for gate; the first of them
// then fails, and the others end with their upload. Every other push is
// held until release or until its upload ends.
type failOrHold struct {
	fakeChunks
	gate, release chan struct{}
	marked, held  atomic.Int64
	failed        atomic.Bool
}

func (f *failOrHold) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	if len(data) > swarm.SpanSize && bytes.HasPrefix(data[swarm.SpanSize:], pushFailMarker) {
		f.marked.Add(1)
		<-f.gate
		if f.failed.CompareAndSwap(false, true) {
			return nil, &node.ChunkError{Code: node.ChunkErrorInternal, Err: errors.New("boom")}
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.held.Add(1)
	defer f.held.Add(-1)
	select {
	case <-f.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return f.fakeChunks.Put(ctx, addr, data, stamp)
}

// TestBytesPostFailedPushAnswersWhileSlotsHeld checks that an upload whose
// push failed gives the failed push's answer while another upload holds
// every push slot, instead of waiting for a slot for each chunk it has left.
func TestBytesPostFailedPushAnswersWhileSlotsHeld(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &failOrHold{gate: make(chan struct{}), release: make(chan struct{})}
	beeSrv := httptest.NewServer(&fakeBee{})
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	router := (&Api{beeURL: beeURL, chunks: chunks, stamping: e.stamping}).newRouter()
	otherIn := make(chan struct{})
	envSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Upload") == "other" {
			close(otherIn)
		}
		router.ServeHTTP(w, r)
	}))
	t.Cleanup(envSrv.Close)
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait) // after release, which runs first
	t.Cleanup(func() { close(chunks.release) })

	// The failing upload fills every slot with pushes that wait at the gate,
	// and has more chunks than that left. Each starts with the marker.
	failing := make([]byte, 4*pusher.ConcurrentPushes*swarm.ChunkSize)
	_, _ = rand.Read(failing)
	for i := 0; i < len(failing); i += swarm.ChunkSize {
		copy(failing[i:], pushFailMarker)
	}
	type answer struct {
		status int
		body   []byte
	}
	answered := make(chan answer, 1)
	wg.Go(func() {
		status, _, body := postBytes(t, envSrv.URL+"/bytes", failing, directUpload(e.batch.id, "Swarm-Redundancy-Level", "0"))
		answered <- answer{status, body}
	})
	if err := waitFor(10*time.Second, func() bool { return chunks.marked.Load() == pusher.ConcurrentPushes }); err != nil {
		t.Fatal("the failing upload did not fill every slot")
	}

	// The other upload waits for a slot too, and takes every slot as the
	// failing upload's pushes end.
	other := make([]byte, 2*pusher.ConcurrentPushes*swarm.ChunkSize)
	_, _ = rand.Read(other)
	wg.Go(func() {
		// Its pushes are held until the test ends, which cancels the
		// request, so its answer doesn't matter.
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, envSrv.URL+"/bytes", bytes.NewReader(other))
		if err != nil {
			panic(err)
		}
		for k, v := range directUpload(e.batch.id, "Swarm-Redundancy-Level", "0", "X-Test-Upload", "other") {
			req.Header.Set(k, v)
		}
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	})
	<-otherIn
	time.Sleep(100 * time.Millisecond)

	close(chunks.gate)
	select {
	case got := <-answered:
		var msg struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal(got.body, &msg); err != nil || got.status != http.StatusInternalServerError || msg.Message != "done split failed" {
			t.Fatalf("got %d %s, want 500 %q", got.status, got.body, "done split failed")
		}
	// The upload still stamps and hands off the chunks it has left, which
	// takes over a second here and several on a busy CI runner with the
	// race detector. Without the fix it never answers before the test ends.
	case <-time.After(30 * time.Second):
		t.Fatalf("no answer after the push failed: the upload waits for slots the other upload holds (%d held)", chunks.held.Load())
	}
}

// countingStamper issues well-formed stamps that no node would accept, and
// counts them.
type countingStamper struct {
	n atomic.Int64
}

func (s *countingStamper) Stamp(_, _ swarm.Address) (*postage.Stamp, error) {
	s.n.Add(1)
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65)), nil
}

func (s *countingStamper) BatchId() []byte { return make([]byte, 32) }

// untilDone is a node service whose pushes end only with their upload, and
// that counts the pushes that ended.
type untilDone struct {
	fakeChunks
	ended atomic.Int64
}

func (u *untilDone) Put(ctx context.Context, _ swarm.Address, _, _ []byte) (*node.UploadReceipt, error) {
	<-ctx.Done()
	u.ended.Add(1)
	return nil, ctx.Err()
}

// TestPushPutterStopsWithRequest checks that a direct upload whose request
// ended while pushes were running fails its next chunk at once, before
// stamping it: the pushes the request's end cut short are not failed
// pushes, after which an upload stamps and sends on every chunk it has left.
func TestPushPutterStopsWithRequest(t *testing.T) {
	chunks := &untilDone{}
	stamper := &countingStamper{}
	ctx, cancel := context.WithCancel(t.Context())
	p := (&Api{chunks: chunks}).newPushPutter(ctx, stamper)
	t.Cleanup(p.cleanup)
	first, err := cac.New([]byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := cac.New([]byte("second"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Put(ctx, first); err != nil {
		t.Fatalf("first chunk: %v", err)
	}

	cancel()
	if err := waitFor(30*time.Second, func() bool { return chunks.ended.Load() == 1 }); err != nil {
		t.Fatal("the push did not end with the request")
	}
	if err := p.Put(ctx, second); !errors.Is(err, context.Canceled) {
		t.Fatalf("chunk after the request ended: got %v, want %v", err, context.Canceled)
	}
	if n := stamper.n.Load(); n != 1 {
		t.Fatalf("%d stamps issued, want 1: none for the chunk after the request ended", n)
	}
}
