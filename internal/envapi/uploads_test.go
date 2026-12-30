// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploads"
	"github.com/spf13/viper"
)

// gatedChunks is a node that takes chunks only once it is open: until then a
// Put waits, as one to a slow network, until it is canceled.
type gatedChunks struct {
	open  chan struct{}
	mu    sync.Mutex
	taken map[string][]byte
}

func newGatedChunks() *gatedChunks {
	return &gatedChunks{open: make(chan struct{}), taken: make(map[string][]byte)}
}

func (c *gatedChunks) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if data, ok := c.taken[addr.String()]; ok {
		return swarm.NewChunk(addr, data), nil
	}
	return nil, &node.ChunkError{Address: addr, Code: node.ChunkErrorNotFound, Err: storage.ErrNotFound}
}

func (c *gatedChunks) Put(ctx context.Context, addr swarm.Address, data, _ []byte) (*node.UploadReceipt, error) {
	select {
	case <-c.open:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.taken[addr.String()] = data
	return &node.UploadReceipt{Address: addr}, nil
}

func (c *gatedChunks) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.taken)
}

// ownEnv is an envelope over a node's data directory. It can be stopped and
// started again with another setting, as a node is.
type ownEnv struct {
	st     *stampingEnv
	dir    string
	db     *storer.DB // the node's upload and pin store
	chunks *gatedChunks
	bee    *fakeBee
	beeURL string

	srv *Server
	url string
}

func newOwnEnv(t *testing.T) *ownEnv {
	t.Helper()
	e := &ownEnv{st: newStampingEnv(t, usableBatch()), dir: t.TempDir(), db: newUploadStore(t), chunks: newGatedChunks(), bee: &fakeBee{}}
	srv := httptest.NewServer(e.bee)
	t.Cleanup(srv.Close)
	e.beeURL = strings.TrimPrefix(srv.URL, "http://")
	return e
}

func (e *ownEnv) tryStart(t *testing.T, enabled bool) error {
	t.Helper()
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, e.beeURL)
	cfg.Set(optionDataDir, e.dir)
	cfg.Set(optionEnvelopeUploadStore, enabled)
	e.srv = &Server{}
	addr, err := e.srv.start(t.Context(), &node.Bee{
		Chunks:        e.chunks,
		Overlay:       swarm.RandAddress(t),
		Stabilized:    func() bool { return true },
		Stamping:      e.st.stamping,
		Uploads:       e.db,
		Pinning:       &testPins{db: e.db},
		Cache:         discardPutter{},
		Stewardship:   &fakeStewardship{},
		AccessControl: &node.AccessControl{},
	}, cfg)
	e.url = "http://" + addr
	t.Cleanup(func() { _ = e.srv.Stop() })
	return err
}

func (e *ownEnv) start(t *testing.T, enabled bool) {
	t.Helper()
	if err := e.tryStart(t, enabled); err != nil {
		t.Fatal(err)
	}
}

func (e *ownEnv) stop(t *testing.T) {
	t.Helper()
	start := time.Now()
	if err := e.srv.Stop(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("stop took %s", d)
	}
}

func (e *ownEnv) do(t *testing.T, method, path string, body []byte, header ...string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, e.url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, b
}

// upload posts data to /bytes and returns its reference and tag.
func (e *ownEnv) upload(t *testing.T, data []byte, header ...string) (string, uint64) {
	t.Helper()
	header = append([]string{"Swarm-Postage-Batch-Id", hex.EncodeToString(e.st.batch.id)}, header...)
	resp, b := e.do(t, http.MethodPost, "/bytes", data, header...)
	var got struct {
		Reference string `json:"reference"`
	}
	if err := json.Unmarshal(b, &got); err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("upload: got %d %s", resp.StatusCode, b)
	}
	tag, err := strconv.ParseUint(resp.Header.Get("Swarm-Tag"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return got.Reference, tag
}

func (e *ownEnv) tag(t *testing.T, id uint64) tagResponse {
	t.Helper()
	resp, b := e.do(t, http.MethodGet, "/tags/"+strconv.FormatUint(id, 10), nil)
	var tag tagResponse
	if err := json.Unmarshal(b, &tag); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("tag %d: got %d %s", id, resp.StatusCode, b)
	}
	return tag
}

// waitSynced waits until every chunk of the tag is on the network.
func (e *ownEnv) waitSynced(t *testing.T, id uint64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		tag := e.tag(t, id)
		if tag.Split > 0 && tag.Synced == tag.Split-tag.Seen {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("tag %d: synced %d of %d", id, tag.Synced, tag.Split)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *ownEnv) wantStoreDir(t *testing.T, want bool) {
	t.Helper()
	_, err := os.Stat(filepath.Join(e.dir, uploadStoreDir))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if have := err == nil; have != want {
		t.Fatalf("store directory exists: %t, want %t", have, want)
	}
}

// ownTestData returns n bytes that make chunks that are all different.
func ownTestData(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i>>12) + seed + byte(i%7)
	}
	return b
}

// TestOwnUploads uploads with the envelope's own store on: the content can be
// read while it waits, and goes to the node's Put, never to its upload store.
func TestOwnUploads(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	e.wantStoreDir(t, true)

	data := ownTestData(5*swarm.ChunkSize, 1)
	ref, tag := e.upload(t, data)
	if tag != uploads.FirstTag {
		t.Fatalf("have tag %d, want %d", tag, uint64(uploads.FirstTag))
	}
	if tag := e.tag(t, tag); tag.Split == 0 || tag.Synced != 0 || tag.Address.String() != ref {
		t.Fatalf("have tag %+v", tag)
	}

	check := func() {
		t.Helper()
		if resp, b := e.do(t, http.MethodGet, "/bytes/"+ref, nil); resp.StatusCode != http.StatusOK || !bytes.Equal(b, data) {
			t.Fatalf("download: got %d, %d bytes", resp.StatusCode, len(b))
		}
		if resp, _ := e.do(t, http.MethodGet, "/chunks/"+ref, nil); resp.StatusCode != http.StatusOK {
			t.Fatalf("chunk download: got %d", resp.StatusCode)
		}
	}
	check()
	noCache := func(path string) (*http.Response, []byte) {
		t.Helper()
		e.bee.method = ""
		return e.do(t, http.MethodGet, path, nil, "Swarm-Cache", "false")
	}
	// Bee would serve these, but can't see the content yet.
	if resp, b := noCache("/bytes/" + ref); resp.StatusCode != http.StatusOK || !bytes.Equal(b, data) || e.bee.method != "" {
		t.Fatalf("download without the cache: got %d, %d bytes, bee got %q", resp.StatusCode, len(b), e.bee.method)
	}
	if resp, _ := noCache("/chunks/" + ref); resp.StatusCode != http.StatusOK || e.bee.method != "" {
		t.Fatalf("chunk download without the cache: got %d, bee got %q", resp.StatusCode, e.bee.method)
	}
	for _, path := range []string{"/chunks/" + ref + ref, "/chunks/" + strings.Repeat("ab", 32), "/bytes/" + strings.Repeat("ab", 32)} {
		if resp, _ := noCache(path); resp.Header.Get("X-From-Bee") == "" {
			t.Fatalf("GET %s without the cache did not go to bee", path)
		}
	}
	e.bee.method = ""
	for _, path := range []string{"/chunks/", "/v1/chunks/"} {
		if resp, _ := e.do(t, http.MethodHead, path+ref, nil, "Swarm-Cache", "false"); resp.StatusCode != http.StatusOK || e.bee.method != "" {
			t.Fatalf("HEAD %s of a waiting chunk: got %d, bee got %q; want 200 from the envelope", path, resp.StatusCode, e.bee.method)
		}
	}
	if e.chunks.count() != 0 {
		t.Fatal("the node took chunks while closed")
	}

	close(e.chunks.open)
	e.waitSynced(t, tag)
	check() // from the node now
	for _, path := range []string{"/bytes/", "/chunks/"} {
		if resp, _ := noCache(path + ref); resp.Header.Get("X-From-Bee") == "" {
			t.Fatalf("GET %s of sent content without the cache did not go to bee", path)
		}
	}
	addr := swarm.MustParseHexAddress(ref)
	if has, err := e.db.ChunkStore().Has(t.Context(), addr); err != nil || has {
		t.Fatalf("chunk in the node's upload store: %t, %v", has, err)
	}
	if resp, _ := e.do(t, http.MethodHead, "/chunks/"+ref, nil); resp.Header.Get("X-From-Bee") == "" {
		t.Fatal("HEAD of a chunk that was sent did not go to bee")
	}

	families, err := e.srv.metrics.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range families {
		found = found || f.GetName() == "envelope_upload_queue_puts_total"
	}
	if !found {
		t.Error("the queue's metrics are not served")
	}
	e.stop(t)
}

// TestOwnUploadsTurnedOff stops the node with chunks waiting and starts it
// with the option off: they are still sent, their tag stays, and new uploads
// go to the node.
func TestOwnUploadsTurnedOff(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	data := ownTestData(3*swarm.ChunkSize, 2)
	ref, tag := e.upload(t, data)
	e.stop(t)
	if e.chunks.count() != 0 {
		t.Fatal("the node took chunks while closed")
	}

	e.start(t, false)
	if resp, b := e.do(t, http.MethodGet, "/bytes/"+ref, nil); resp.StatusCode != http.StatusOK || !bytes.Equal(b, data) {
		t.Fatalf("download after a restart: got %d, %d bytes", resp.StatusCode, len(b))
	}
	_, nodeTag := e.upload(t, ownTestData(10, 3))
	if nodeTag != 1 {
		t.Fatalf("have tag %d for an upload to the node, want 1", nodeTag)
	}
	if s, err := e.db.Session(nodeTag); err != nil || s.Split == 0 {
		t.Fatalf("the node's tag: split %d, %v", s.Split, err)
	}

	_, b := e.do(t, http.MethodGet, "/tags", nil)
	var list struct {
		Tags []tagResponse `json:"tags"`
	}
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Tags) != 2 || list.Tags[0].Uid != nodeTag || list.Tags[1].Uid != tag {
		t.Fatalf("GET /tags: %s", b)
	}

	close(e.chunks.open)
	e.waitSynced(t, tag)
	e.stop(t)

	e.start(t, true) // and on again
	if _, next := e.upload(t, ownTestData(10, 4)); next != tag+1 {
		t.Fatalf("have tag %d, want %d", next, tag+1)
	}
	if tag := e.tag(t, nodeTag); tag.Split == 0 {
		t.Fatal("the node's tag is gone")
	}
}

// TestOwnUploadsOff checks that with the option off, and never on, there is
// no store and uploads go to the node as before.
func TestOwnUploadsOff(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, false)
	ref, tag := e.upload(t, ownTestData(10, 5))
	if tag != 1 || e.srv.uploads != nil {
		t.Fatalf("have tag %d, own uploads %v; want the node's", tag, e.srv.uploads)
	}
	if resp, _ := e.do(t, http.MethodHead, "/chunks/"+ref, nil); resp.Header.Get("X-From-Bee") == "" {
		t.Fatal("HEAD did not go to bee")
	}
	e.stop(t)
	e.wantStoreDir(t, false)

	e.dir = "" // a node in memory
	e.start(t, false)
	if e.srv.uploads != nil {
		t.Fatal("own uploads for a node in memory, with the option off")
	}
	e.stop(t)
	e.start(t, true)
	if _, tag := e.upload(t, ownTestData(10, 6)); tag != uploads.FirstTag {
		t.Fatalf("have tag %d, want %d", tag, uint64(uploads.FirstTag))
	}
}

func TestOwnUploadsPinned(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	data := ownTestData(3*swarm.ChunkSize, 7)
	ref, tag := e.upload(t, data, "Swarm-Pin", "true")
	if _, again := e.upload(t, data, "Swarm-Pin", "true"); again != tag+1 {
		t.Fatalf("have tag %d, want %d", again, tag+1)
	}
	if resp, _ := e.do(t, http.MethodGet, "/pins/"+ref, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("get pin: got %d", resp.StatusCode)
	}
	if has, err := e.db.ChunkStore().Has(t.Context(), swarm.MustParseHexAddress(ref)); err != nil || !has {
		t.Fatalf("pinned chunk in the node: %t, %v", has, err)
	}

	// Content that still waits can be pinned later, too.
	ref, _ = e.upload(t, ownTestData(3*swarm.ChunkSize, 8))
	if resp, b := e.do(t, http.MethodPost, "/pins/"+ref, nil); resp.StatusCode != http.StatusCreated {
		t.Fatalf("pin waiting content: got %d %s", resp.StatusCode, b)
	}
}

// TestOwnUploadsStampAndBatch checks a tagged chunk with both a stamp and a
// batch ID: bee would take it, but doesn't know the tag.
func TestOwnUploadsStampAndBatch(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	_, b := e.do(t, http.MethodPost, "/tags", nil)
	var tag tagResponse
	if err := json.Unmarshal(b, &tag); err != nil || tag.Uid < uploads.FirstTag {
		t.Fatalf("new tag: %s", b)
	}
	ch, err := cac.New([]byte("stamp and batch"))
	if err != nil {
		t.Fatal(err)
	}
	header := []string{
		"Swarm-Tag", strconv.FormatUint(tag.Uid, 10),
		"Swarm-Postage-Stamp", callerStamp(t, e.st, ch),
		"Swarm-Postage-Batch-Id", hex.EncodeToString(e.st.batch.id),
	}
	if resp, b := e.do(t, http.MethodPost, "/chunks", ch.Data(), header...); resp.StatusCode != http.StatusCreated || resp.Header.Get("X-From-Bee") != "" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if split := e.tag(t, tag.Uid).Split; split != 1 {
		t.Fatalf("tag counts %d chunks, want 1", split)
	}
	header[5] = "not hex"
	if resp, _ := e.do(t, http.MethodPost, "/chunks", ch.Data(), header...); resp.Header.Get("X-From-Bee") == "" {
		t.Fatal("a malformed batch ID did not go to bee, which refuses it")
	}
}

// TestOwnUploadsNoCache checks reads that turn the cache off for a waiting
// single owner chunk and on a chunk stream.
func TestOwnUploadsNoCache(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	s := newTestSOC(t, "waiting update")
	if resp, b := e.do(t, http.MethodPost, s.path(), s.body, "Swarm-Postage-Batch-Id", hex.EncodeToString(e.st.batch.id), "Swarm-Deferred-Upload", "true"); resp.StatusCode != http.StatusCreated {
		t.Fatalf("upload: got %d %s", resp.StatusCode, b)
	}
	if resp, b := e.do(t, http.MethodGet, socGetPath(s), nil, "Swarm-Cache", "false"); resp.StatusCode != http.StatusOK || string(b) != "waiting update" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	other := newTestSOC(t, "never uploaded")
	if resp, _ := e.do(t, http.MethodGet, socGetPath(other), nil, "Swarm-Cache", "false"); resp.Header.Get("X-From-Bee") == "" {
		t.Fatal("a chunk that doesn't wait did not go to bee")
	}

	conn := mustDialStream(t, e.url, nil)
	addr := s.chunk.Address().Bytes()
	wantGet(t, roundTrip(t, conn, getReq(addr, pb.CacheOption_CACHE_DISABLE)), addr, pb.Status_STATUS_OK, s.chunk.Data(), "")
}

// TestOwnUploadsBroken checks a store that can't be opened: the node doesn't
// start with the option on, and runs without the store with it off.
func TestOwnUploadsBroken(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	if err := os.WriteFile(filepath.Join(e.dir, uploadStoreDir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := e.tryStart(t, true); err == nil {
		t.Fatal("started without the store it was asked to use")
	}
	e.start(t, false)
	if _, tag := e.upload(t, ownTestData(10, 9)); tag != 1 {
		t.Fatalf("have tag %d, want the node's 1", tag)
	}
}

// TestHeadWaitingProxied checks which HEAD /chunks requests bee still gets.
func TestHeadWaitingProxied(t *testing.T) {
	t.Parallel()
	e := newOwnEnv(t)
	e.start(t, true)
	ref, _ := e.upload(t, ownTestData(10, 10))
	for name, r := range map[string][]string{
		"another chunk": {strings.Repeat("ab", 32)},
		"not hex":       {"name.eth"},
		"other length":  {ref + ref},
		"act":           {ref, "Swarm-Act-Publisher", "02"},
	} {
		if resp, _ := e.do(t, http.MethodHead, "/chunks/"+r[0], nil, r[1:]...); resp.Header.Get("X-From-Bee") == "" {
			t.Errorf("%s: not sent to bee", name)
		}
	}
}
