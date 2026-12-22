// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
)

// memChunks is a node service over one chunk map: pushed chunks can be read
// back, as from the network.
type memChunks struct {
	mu     sync.Mutex
	chunks map[string][]byte
	pushes int
}

func newMemChunks() *memChunks { return &memChunks{chunks: map[string][]byte{}} }

func (m *memChunks) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.chunks[addr.String()]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return swarm.NewChunk(addr, data), nil
}

func (m *memChunks) Put(_ context.Context, addr swarm.Address, data, _ []byte) (*node.UploadReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.chunks[addr.String()] = data
	m.pushes++
	return &node.UploadReceipt{}, nil
}

// newAccess returns access control over a new node key, as the node sets it
// up.
func newAccess(tb testing.TB) (*node.AccessControl, *ecdsa.PrivateKey) {
	tb.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		tb.Fatal(err)
	}
	ctrl := accesscontrol.NewController(accesscontrol.NewLogic(accesscontrol.NewDefaultSession(key)))
	return &node.AccessControl{AccessController: ctrl, Publisher: &key.PublicKey}, key
}

// testPublisher is a valid Swarm-Act-Publisher value: the generator point.
const testPublisher = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"

// publisherHex is key as the Swarm-Act-Publisher header carries it.
func publisherHex(key *ecdsa.PublicKey) string {
	return hex.EncodeToString(crypto.EncodeSecp256k1PublicKey(key))
}

// actEnv starts the envelope with the node's stamping state, a node service
// and access control, in front of a fake bee.
func actEnv(t *testing.T, st *stampingEnv, chunks *memChunks, access *node.AccessControl) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: st.stamping, chunks: chunks, access: access}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// actUpload posts data with ACT and returns the encrypted reference and the
// history address.
func actUpload(t *testing.T, env string, batchID []byte, data []byte, extra ...string) (swarm.Address, swarm.Address, http.Header) {
	t.Helper()
	status, header, body := postBytes(t, env+"/bytes", data, directUpload(batchID, append([]string{"Swarm-Act", "true"}, extra...)...))
	var got struct {
		Reference swarm.Address `json:"reference"`
	}
	if status != http.StatusCreated || json.Unmarshal(body, &got) != nil {
		t.Fatalf("got %d %s, want 201 with a reference", status, body)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil || len(history.Bytes()) != swarm.HashSize {
		t.Fatalf("history address %q, want a 32-byte reference", header.Get("Swarm-Act-History-Address"))
	}
	return got.Reference, history, header
}

// TestBytesACT checks that an ACT POST /bytes is served in-process as bee
// serves it: the content is encrypted even when not asked for (and
// Swarm-Encryption-Forced says so), the reference is encrypted for the
// node's key under a new history, whose address the response carries, and
// a later upload under that history keeps it. An ACT GET and HEAD with the
// node's key as publisher decrypt the reference and serve the data, with
// the decrypted reference as ETag; with the wrong key, they don't.
func TestBytesACT(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)

	data := make([]byte, swarm.ChunkSize+1)
	_, _ = rand.Read(data)
	ref, history, header := actUpload(t, env, e.batch.id, data)
	if header.Get("Swarm-Encryption-Forced") != "true" {
		t.Errorf("Swarm-Encryption-Forced %q, want true", header.Get("Swarm-Encryption-Forced"))
	}
	for _, h := range []string{"Swarm-Tag", "Swarm-Act-History-Address", "Swarm-Encryption-Forced"} {
		if !strings.Contains(strings.Join(header.Values("Access-Control-Expose-Headers"), ","), h) {
			t.Errorf("Access-Control-Expose-Headers %q, want %s in it", header.Values("Access-Control-Expose-Headers"), h)
		}
	}
	// An encrypted reference, a 16-byte nonce and a version byte.
	if n := len(ref.Bytes()); n != 2*swarm.HashSize+16+1 {
		t.Fatalf("reference of %d bytes, want an ACT reference of 81", n)
	}

	// Asked for, encryption is not forced.
	data2 := []byte("second version")
	ref2, history2, header2 := actUpload(t, env, e.batch.id, data2,
		"Swarm-Encrypt", "true", "Swarm-Act-History-Address", history.String())
	if header2.Get("Swarm-Encryption-Forced") != "" {
		t.Errorf("Swarm-Encryption-Forced %q on an encrypted upload, want none", header2.Get("Swarm-Encryption-Forced"))
	}
	if !history2.Equal(history) {
		t.Errorf("history %s after an upload under %s, want it kept", history2, history)
	}

	pub := publisherHex(&key.PublicKey)
	for _, tc := range []struct {
		ref  swarm.Address
		data []byte
	}{{ref, data}, {ref2, data2}} {
		h := map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history.String()}
		resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+tc.ref.String(), h)
		if resp.StatusCode != http.StatusOK || string(body) != string(tc.data) {
			t.Fatalf("GET: status %d, %d bytes, want 200 and the %d bytes uploaded", resp.StatusCode, len(body), len(tc.data))
		}
		ls := loadsave.NewReadonly(chunks, discardPutter{}, redundancy.DefaultDownloadLevel)
		decrypted, err := access.DownloadHandler(t.Context(), ls, tc.ref, &key.PublicKey, history, accesscontrol.LatestTimestamp)
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("%q", decrypted); resp.Header.Get("ETag") != want {
			t.Errorf("ETag %q, want the decrypted reference %s", resp.Header.Get("ETag"), want)
		}
		head, _ := bytesRequest(t, http.MethodHead, env+"/bytes/"+tc.ref.String(), h)
		if head.StatusCode != http.StatusOK || head.Header.Get("ETag") != resp.Header.Get("ETag") {
			t.Errorf("HEAD: status %d, ETag %q, want 200 and %q", head.StatusCode, head.Header.Get("ETag"), resp.Header.Get("ETag"))
		}
	}

	other, _ := newAccess(t)
	h := map[string]string{"Swarm-Act-Publisher": publisherHex(other.Publisher), "Swarm-Act-History-Address": history.String()}
	if resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), h); resp.StatusCode == http.StatusOK {
		t.Errorf("GET with another publisher: status 200 (%d bytes), want an error", len(body))
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestBytesACTErrors checks bee's answers to ACT requests that fail.
func TestBytesACTErrors(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)
	ref, history, _ := actUpload(t, env, e.batch.id, []byte("data"))
	pub := publisherHex(&key.PublicKey)
	unknown := swarm.RandAddress(t).String()

	t.Run("upload under an unknown history", func(t *testing.T) {
		status, _, body := postBytes(t, env+"/bytes", []byte("data"), directUpload(e.batch.id, "Swarm-Act", "true", "Swarm-Act-History-Address", unknown))
		if want := fmt.Sprintf(`{"code":%d,"message":%q}`, http.StatusInternalServerError, msgActUpload); status != http.StatusInternalServerError || strings.TrimSpace(string(body)) != want {
			t.Errorf("got %d %s, want %s", status, body, want)
		}
	})

	for _, tc := range []struct {
		name   string
		ref    string
		header map[string]string
		status int
		msg    string
	}{
		{"unknown history", ref.String(), map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": unknown}, http.StatusNotFound, msgActNotFound},
		{"before the history", ref.String(), map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history.String(), "Swarm-Act-Timestamp": "1"}, http.StatusNotFound, msgActNotFound},
		{"invalid encrypted reference", ref.String()[:2*(2*swarm.HashSize+2)], map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history.String()}, http.StatusBadRequest, "invalid encrypted reference"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+tc.ref, tc.header)
			if want := fmt.Sprintf(`{"code":%d,"message":%q}`, tc.status, tc.msg); resp.StatusCode != tc.status || strings.TrimSpace(string(body)) != want {
				t.Errorf("got %d %s, want %s", resp.StatusCode, body, want)
			}
		})
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestBytesACTRouting checks which ACT requests go to bee: all of them
// without access control, and those with ACT headers bee would refuse.
func TestBytesACTRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	access, key := newAccess(t)
	pub := publisherHex(&key.PublicKey)
	ref := swarm.RandAddress(t).String()
	act := map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": ref}
	for _, tc := range []struct {
		name     string
		method   string
		path     string
		header   map[string]string
		noAccess bool
	}{
		{"get without access control", http.MethodGet, "/bytes/" + ref, act, true},
		{"post without access control", http.MethodPost, "/bytes", directUpload(e.batch.id, "Swarm-Act", "true"), true},
		{"bad act flag", http.MethodPost, "/bytes", directUpload(e.batch.id, "Swarm-Act", "yes"), false},
		{"bad upload history", http.MethodPost, "/bytes", directUpload(e.batch.id, "Swarm-Act", "true", "Swarm-Act-History-Address", "zz"), false},
		{"bad publisher", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": "02ab", "Swarm-Act-History-Address": ref}, false},
		{"bad history", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": "zz"}, false},
		{"bad timestamp", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": ref, "Swarm-Act-Timestamp": "now"}, false},
		{"act cache off", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": ref, "Swarm-Cache": "false"}, false},
		{"bzz without access control", http.MethodGet, "/bzz/" + ref + "/", act, true},
		{"bzz, bad publisher", http.MethodGet, "/bzz/" + ref + "/", map[string]string{"Swarm-Act-Publisher": "02ab", "Swarm-Act-History-Address": ref}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := access
			if tc.noAccess {
				a = nil
			}
			env, bee := actEnv(t, e, newMemChunks(), a)
			var status int
			if tc.method == http.MethodPost {
				status, _, _ = postBytes(t, env+tc.path, []byte("data"), tc.header)
			} else {
				resp, _ := bytesRequest(t, tc.method, env+tc.path, tc.header)
				status = resp.StatusCode
			}
			if bee.method != tc.method || bee.path != tc.path {
				t.Errorf("status %d, bee got %q %q, want %s %s", status, bee.method, bee.path, tc.method, tc.path)
			}
		})
	}
}

// TestBytesACTStored checks that a deferred ACT POST /bytes puts the new
// history and access control trie in the node's upload store under the
// upload's tag, stamped as the data is, for the pusher to push, and that
// the tag names what bee's tag names: the trie, whose Done ends the upload
// session first.
func TestBytesACTStored(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	db := newUploadStore(t)
	access, _ := newAccess(t)
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: e.stamping, chunks: newMemChunks(), uploads: db, access: access}
	srv := httptest.NewServer(api.newRouter())
	t.Cleanup(srv.Close)

	data := []byte("deferred act upload")
	status, header, body := postBytes(t, srv.URL+"/bytes", data, map[string]string{
		"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id),
		"Swarm-Act":              "true",
		"Swarm-Redundancy-Level": "0",
	})
	if status != http.StatusCreated {
		t.Fatalf("got %d %s, want 201", status, body)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil {
		t.Fatal(err)
	}
	if has, err := db.ChunkStore().Has(t.Context(), history); err != nil || !has {
		t.Errorf("history root %s not in the upload store (err %v)", history, err)
	}
	tag, err := strconv.ParseUint(header.Get("Swarm-Tag"), 10, 64)
	if err != nil {
		t.Fatalf("Swarm-Tag %q: %v", header.Get("Swarm-Tag"), err)
	}
	s, err := db.Session(tag)
	if err != nil {
		t.Fatal(err)
	}
	// One encrypted data chunk, and the history's and the trie's chunks.
	if s.Split <= 1 {
		t.Errorf("tag split %d, want the data chunk and the ACT chunks", s.Split)
	}
	ls := loadsave.NewReadonly(db.ChunkStore(), discardPutter{}, redundancy.DefaultDownloadLevel)
	var got struct {
		Reference swarm.Address `json:"reference"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	plain, err := access.DownloadHandler(t.Context(), ls, got.Reference, access.Publisher, history, accesscontrol.LatestTimestamp)
	if err != nil {
		t.Fatalf("decrypt from the upload store: %v", err)
	}
	// Bee's upload session ends at the first Done, which is the trie's: the
	// tag names the trie, not the data.
	h, err := accesscontrol.NewHistoryReference(ls, history)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := h.Lookup(t.Context(), accesscontrol.LatestTimestamp)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Address.Equal(entry.Reference()) {
		t.Errorf("tag address %s, want the trie's %s, as bee names it (data %s)", s.Address, entry.Reference(), plain)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want the upload in-process", bee.method, bee.path)
	}
}

// TestBytesACTEmptyReference checks that an ACT reference that decrypts to
// the all-zero address gets bee's 400, with no body on HEAD.
func TestBytesACTEmptyReference(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)

	putter := storage.PutterFunc(func(ctx context.Context, ch swarm.Chunk) error {
		_, err := chunks.Put(ctx, ch.Address(), ch.Data(), nil)
		return err
	})
	ls := loadsave.New(chunks, discardPutter{}, func() pipeline.Interface {
		return builder.NewPipelineBuilder(t.Context(), putter, false, redundancy.NONE)
	}, redundancy.DefaultDownloadLevel)
	zero := swarm.NewAddress(make([]byte, 2*swarm.HashSize))
	_, history, ref, err := access.UploadHandler(t.Context(), ls, zero, access.Publisher, swarm.ZeroAddress)
	if err != nil {
		t.Fatal(err)
	}

	h := map[string]string{"Swarm-Act-Publisher": publisherHex(&key.PublicKey), "Swarm-Act-History-Address": history.String()}
	resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), h)
	if want := fmt.Sprintf(`{"code":400,"message":%q}`, msgEmptyAddress); resp.StatusCode != http.StatusBadRequest || strings.TrimSpace(string(body)) != want {
		t.Errorf("GET: got %d %s, want %s", resp.StatusCode, body, want)
	}
	head, _ := bytesRequest(t, http.MethodHead, env+"/bytes/"+ref.String(), h)
	if head.StatusCode != http.StatusBadRequest || head.ContentLength > 0 {
		t.Errorf("HEAD: got %d with Content-Length %d, want 400 and no body", head.StatusCode, head.ContentLength)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// memPutter stores chunks in chunks, as pushed.
func memPutter(chunks *memChunks) storage.Putter {
	return storage.PutterFunc(func(ctx context.Context, ch swarm.Chunk) error {
		_, err := chunks.Put(ctx, ch.Address(), ch.Data(), nil)
		return err
	})
}

// storeEncryptedSite stores the test site in chunks encrypted, as an ACT
// POST /bzz does (it always encrypts), and returns the manifest's 64-byte
// reference.
func storeEncryptedSite(t *testing.T, chunks *memChunks) swarm.Address {
	t.Helper()
	ctx := t.Context()
	putter := memPutter(chunks)
	m, err := manifest.NewDefaultManifest(loadsave.New(chunks, discardPutter{}, func() pipeline.Interface {
		return builder.NewPipelineBuilder(ctx, putter, true, redundancy.NONE)
	}, redundancy.NONE), true)
	if err != nil {
		t.Fatal(err)
	}
	files, rootMeta := testSite()
	for _, f := range files {
		ref, err := builder.FeedPipeline(ctx, builder.NewPipelineBuilder(ctx, putter, true, redundancy.NONE), strings.NewReader(f.body))
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Add(ctx, f.path, manifest.NewEntry(ref, f.meta)); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Add(ctx, manifest.RootPath, manifest.NewEntry(swarm.ZeroAddress, rootMeta)); err != nil {
		t.Fatal(err)
	}
	ref, err := m.Store(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

// actSite encrypts plain, a 64-byte reference, for the node's key under a
// new history, as an ACT upload does. It returns the encrypted reference
// and the history address.
func actSite(t *testing.T, chunks *memChunks, access *node.AccessControl, plain swarm.Address) (swarm.Address, swarm.Address) {
	t.Helper()
	putter := memPutter(chunks)
	ls := loadsave.New(chunks, discardPutter{}, func() pipeline.Interface {
		return builder.NewPipelineBuilder(t.Context(), putter, false, redundancy.NONE)
	}, redundancy.DefaultDownloadLevel)
	_, history, ref, err := access.UploadHandler(t.Context(), ls, plain, access.Publisher, swarm.ZeroAddress)
	if err != nil {
		t.Fatal(err)
	}
	return ref, history
}

// TestBzzACT checks that an ACT GET and HEAD /bzz/{address}/{path} are
// served in-process as bee serves them: the reference is decrypted with the
// node's access control, then the manifest at the decrypted reference is
// read and the path served from it. Bee's answers to a failed decryption
// are the ones /bytes gives; a reference that decrypts to all zeros is no
// manifest (404), as bee doesn't check it on /bzz.
func TestBzzACT(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)

	ref, history := actSite(t, chunks, access, storeEncryptedSite(t, chunks))
	zeroRef, zeroHistory := actSite(t, chunks, access, swarm.NewAddress(make([]byte, 2*swarm.HashSize)))

	pub := publisherHex(&key.PublicKey)
	act := map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history.String()}
	other, _ := newAccess(t)

	tests := []struct {
		name, method, path string
		header             map[string]string
		status             int
		body               string // checked when not empty
	}{
		{"index document", http.MethodGet, "/bzz/" + ref.String() + "/", act, http.StatusOK, "<h1>home</h1>"},
		{"file in a directory", http.MethodGet, "/bzz/" + ref.String() + "/dir/b.txt", act, http.StatusOK, "inside dir"},
		{"error document", http.MethodGet, "/bzz/" + ref.String() + "/nope", act, http.StatusOK, "<h1>not here</h1>"},
		{"head", http.MethodHead, "/bzz/" + ref.String() + "/a.txt", act, http.StatusOK, ""},
		{"under v1", http.MethodGet, "/v1/bzz/" + ref.String() + "/a.txt", act, http.StatusOK, "abcdefghijklmnopqrstuvwxyz"},
		{"unknown history", http.MethodGet, "/bzz/" + ref.String() + "/", map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": swarm.RandAddress(t).String()}, http.StatusNotFound, fmt.Sprintf(`{"code":404,"message":%q}`, msgActNotFound)},
		{"invalid encrypted reference", http.MethodGet, "/bzz/" + ref.String()[:2*(2*swarm.HashSize+2)] + "/", act, http.StatusBadRequest, `{"code":400,"message":"invalid encrypted reference"}`},
		{"another publisher", http.MethodGet, "/bzz/" + ref.String() + "/", map[string]string{"Swarm-Act-Publisher": publisherHex(other.Publisher), "Swarm-Act-History-Address": history.String()}, http.StatusNotFound, ""},
		{"all-zero reference", http.MethodGet, "/bzz/" + zeroRef.String() + "/", map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": zeroHistory.String()}, http.StatusNotFound, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := bytesRequest(t, tc.method, env+tc.path, tc.header)
			if resp.StatusCode != tc.status || tc.body != "" && strings.TrimSpace(string(body)) != tc.body {
				t.Fatalf("got %d %q, want %d %q", resp.StatusCode, body, tc.status, tc.body)
			}
			if tc.method == http.MethodHead && resp.Header.Get("Content-Length") != "26" {
				t.Errorf("HEAD: Content-Length %q, want 26", resp.Header.Get("Content-Length"))
			}
		})
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestACTWriteErrorsBucketFull checks that an ACT upload and a grantee list
// create or update that hit a full bucket answer 402, as bee does.
func TestACTWriteErrorsBucketFull(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("store history: %w", postage.ErrBucketFull)
	for _, tc := range []struct {
		name   string
		mapErr func(error) (int, string)
	}{
		{"act upload", actUploadError},
		{"grantee create", func(err error) (int, string) { return granteeUpdateError(err, false) }},
		{"grantee update", func(err error) (int, string) { return granteeUpdateError(err, true) }},
	} {
		if status, msg := tc.mapErr(err); status != http.StatusPaymentRequired || msg != msgBatchOverissued {
			t.Errorf("%s: got %d %q, want 402 %q", tc.name, status, msg, msgBatchOverissued)
		}
	}
}
