// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
)

// The owner, topic and reference of bee's own POST /feeds test (bee's
// pkg/api/feed_test.go, TestFeed_Post).
const (
	beeFeedOwner = "8d3766440f0d7b949a5e32995d09619a7f86e632"
	beeFeedTopic = "aabbcc"
	beeFeedRef   = "891a1d1c8436c792d02fc2e8883fef7ab387eaeaacd25aa9f518be7be7856d54"
)

// feedMeta reads the root metadata of the feed manifest at ref.
func feedMeta(t *testing.T, getter storage.Getter, ref swarm.Address) map[string]string {
	t.Helper()
	m, err := manifest.NewDefaultManifestReference(ref, loadsave.NewReadonly(getter, discardPutter{}, redundancy.DefaultDownloadLevel))
	if err != nil {
		t.Fatal(err)
	}
	e, err := m.Lookup(t.Context(), manifest.RootPath)
	if err != nil {
		t.Fatalf("lookup root: %v", err)
	}
	return e.Metadata()
}

// TestFeedPostMatchesBee checks that POST /feeds/{owner}/{topic} served
// in-process gives the reference bee's own test expects, deferred (bee's
// default) or direct, with bee's headers: no Swarm-Tag and no ETag. The
// manifest names the owner, the topic and a sequence feed, and GET /bzz
// reads it as a feed without updates.
func TestFeedPostMatchesBee(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header func(batchID []byte) map[string]string
	}{
		{"deferred", func(id []byte) map[string]string {
			return map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(id), "Swarm-Deferred-Upload": "true"}
		}},
		{"default", func(id []byte) map[string]string {
			return map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(id)}
		}},
		{"direct", func(id []byte) map[string]string { return directUpload(id) }},
		{"pinned", func(id []byte) map[string]string { return directUpload(id, "Swarm-Pin", "true") }},
		{"v1", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			db := newUploadStore(t)
			chunks := newMemChunks()
			env, bee := countingEnvOver(t, e, chunks, &countingCleanups{DB: db})
			path, header := "/feeds/", directUpload(e.batch.id)
			if tc.header != nil {
				header = tc.header(e.batch.id)
			} else {
				path = "/v1/feeds/"
			}
			status, respHeader, body := postBzz(t, env+path+beeFeedOwner+"/"+beeFeedTopic, nil, header)
			ref := bzzReference(t, status, body)
			if ref.String() != beeFeedRef {
				t.Fatalf("reference %s, want %s (bee)", ref, beeFeedRef)
			}
			for _, h := range []string{"Swarm-Tag", "ETag", "Swarm-Act-History-Address", "Swarm-Encryption-Forced", "Access-Control-Expose-Headers"} {
				if respHeader.Get(h) != "" {
					t.Errorf("%s %q, want none, as bee", h, respHeader.Get(h))
				}
			}

			// The manifest is in the upload store or was pushed.
			var getter storage.Getter = db.ChunkStore()
			if has, _ := db.ChunkStore().Has(t.Context(), ref); !has {
				getter = chunks
			}
			meta := feedMeta(t, getter, ref)
			if meta[feedMetadataEntryOwner] != beeFeedOwner || meta[feedMetadataEntryTopic] != beeFeedTopic || meta[feedMetadataEntryType] != "Sequence" {
				t.Errorf("manifest metadata %v, want owner %s, topic %s, Sequence", meta, beeFeedOwner, beeFeedTopic)
			}
			if bee.method != "" {
				t.Errorf("bee got %s %s, want the upload in-process", bee.method, bee.path)
			}
		})
	}
}

// countingEnvOver starts the envelope with a node service that keeps pushed
// chunks and an upload store that counts its cleanups.
func countingEnvOver(t *testing.T, st *stampingEnv, chunks *memChunks, uploads *countingCleanups) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	env := newEnvWith(t, bee, &Api{stamping: st.stamping, chunks: chunks, uploads: uploads})
	return env, bee
}

// newEnvWith starts api, in front of bee.
func newEnvWith(t *testing.T, bee *fakeBee, api *Api) string {
	t.Helper()
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	api.beeURL, _ = url.Parse(beeSrv.URL)
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL
}

// TestFeedPostReadsAsFeed checks that the manifest a POST /feeds makes is
// read by GET /bzz as a feed: without updates, bee's 404 "no update found".
func TestFeedPostReadsAsFeed(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	env, _ := actEnv(t, e, chunks, nil)
	status, _, body := postBzz(t, env+"/feeds/"+beeFeedOwner+"/"+beeFeedTopic, nil, directUpload(e.batch.id))
	ref := bzzReference(t, status, body)
	resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+ref.String()+"/", nil)
	if want := `{"code":404,"message":"no update found"}`; resp.StatusCode != http.StatusNotFound || strings.TrimSpace(string(got)) != want {
		t.Errorf("GET /bzz: %d %s, want %s", resp.StatusCode, got, want)
	}
}

// TestFeedPostACT checks an ACT POST /feeds as bee serves it: the manifest
// is encrypted (Swarm-Encryption-Forced says so), its reference encrypted
// for the node's key under a new history, which the response names, with
// bee's Access-Control-Expose-Headers. An upload under an unknown history
// fails with bee's 500 and leaves nothing for the pusher.
func TestFeedPostACT(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	db := &countingCleanups{DB: newUploadStore(t)}
	chunks := newMemChunks()
	access, key := newAccess(t)
	bee := &fakeBee{}
	env := newEnvWith(t, bee, &Api{stamping: e.stamping, chunks: chunks, uploads: db, access: access})

	status, header, body := postBzz(t, env+"/feeds/"+beeFeedOwner+"/"+beeFeedTopic, nil, directUpload(e.batch.id, "Swarm-Act", "true"))
	ref := bzzReference(t, status, body)
	if n := len(ref.Bytes()); n != 2*swarm.HashSize+16+1 {
		t.Fatalf("reference of %d bytes, want an ACT reference of 81", n)
	}
	if header.Get("Swarm-Encryption-Forced") != "true" {
		t.Errorf("Swarm-Encryption-Forced %q, want true", header.Get("Swarm-Encryption-Forced"))
	}
	if got, want := strings.Join(header.Values("Access-Control-Expose-Headers"), ", "), "Swarm-Act-History-Address, Swarm-Encryption-Forced"; got != want {
		t.Errorf("Access-Control-Expose-Headers %q, want %q", got, want)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil {
		t.Fatal(err)
	}
	ls := loadsave.NewReadonly(chunks, discardPutter{}, redundancy.DefaultDownloadLevel)
	plain, err := access.DownloadHandler(t.Context(), ls, ref, &key.PublicKey, history, accesscontrol.LatestTimestamp)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if len(plain.Bytes()) != 2*swarm.HashSize {
		t.Fatalf("manifest reference of %d bytes, want an encrypted one of 64", len(plain.Bytes()))
	}
	if meta := feedMeta(t, chunks, plain); meta[feedMetadataEntryOwner] != beeFeedOwner {
		t.Errorf("manifest metadata %v, want owner %s", meta, beeFeedOwner)
	}

	stored := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id), "Swarm-Act": "true", "Swarm-Act-History-Address": swarm.RandAddress(t).String()}
	status, _, body = postBzz(t, env+"/feeds/"+beeFeedOwner+"/"+beeFeedTopic, nil, stored)
	if want := fmt.Sprintf(`{"code":500,"message":%q}`, msgActUpload); status != http.StatusInternalServerError || strings.TrimSpace(string(body)) != want {
		t.Errorf("unknown history: got %d %s, want %s", status, body, want)
	}
	if n := db.cleanups.Load(); n != 1 {
		t.Errorf("%d sessions cleaned up, want the failed upload's", n)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestFeedPostErrors checks that a POST /feeds the envelope serves fails
// with bee's status and message.
func TestFeedPostErrors(t *testing.T) {
	pushErr := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Code: code, Err: err}
	}
	tests := []struct {
		name       string
		batch      testBatch
		batchID    []byte
		uploadErr  error
		wantStatus int
		wantMsg    string
	}{
		{name: "unknown batch", batch: usableBatch(), batchID: bytes.Repeat([]byte{0xcc}, 32), wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "could not sync", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), wantStatus: http.StatusInternalServerError, wantMsg: "could not sync chunk"},
		{name: "push failed", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInternal, errors.New("boom")), wantStatus: http.StatusInternalServerError, wantMsg: "done split failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			env, bee := stampEnv(t, &fakeChunks{uploadErr: tc.uploadErr}, e.stamping)
			id := tc.batchID
			if id == nil {
				id = e.batch.id
			}
			status, _, body := postBzz(t, env+"/feeds/"+beeFeedOwner+"/"+beeFeedTopic, nil, directUpload(id))
			var got struct {
				Message string `json:"message"`
				Code    int    `json:"code"`
			}
			if err := json.Unmarshal(body, &got); err != nil || status != tc.wantStatus || got.Message != tc.wantMsg {
				t.Fatalf("got %d %s, want %d %q", status, body, tc.wantStatus, tc.wantMsg)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
			}
		})
	}
}

// TestFeedPostRouting checks which POST /feeds requests the envelope serves
// itself: those whose owner, topic and the headers bee reads parse as bee
// parses them, Swarm-Tag and Swarm-Encrypt left unread, as bee leaves them.
// Bee gets the rest, bodies declared over its limit and GET.
func TestFeedPostRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	access, _ := newAccess(t)
	owner, topic := beeFeedOwner, beeFeedTopic
	tests := []struct {
		name, method, path string
		header             map[string]string
		body               []byte
		noAccess           bool
		inProcess          bool
	}{
		{name: "feed", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id), inProcess: true},
		{name: "owner with 0x", path: "/feeds/0x" + owner + "/" + topic, header: directUpload(e.batch.id), inProcess: true},
		{name: "malformed tag unread", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Tag", "x"), inProcess: true},
		{name: "malformed encrypt unread", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Encrypt", "x"), inProcess: true},
		{name: "body at the limit", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id), body: make([]byte, swarm.ChunkWithSpanSize), inProcess: true},
		{name: "act", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Act", "true"), inProcess: true},
		{name: "body over the limit", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id), body: make([]byte, swarm.ChunkWithSpanSize+1)},
		{name: "short owner", path: "/feeds/" + owner[2:] + "/" + topic, header: directUpload(e.batch.id)},
		{name: "owner not hex", path: "/feeds/" + owner[:38] + "zz/" + topic, header: directUpload(e.batch.id)},
		{name: "zero owner", path: "/feeds/" + strings.Repeat("0", 40) + "/" + topic, header: directUpload(e.batch.id)},
		{name: "topic not hex", path: "/feeds/" + owner + "/abc", header: directUpload(e.batch.id)},
		{name: "no batch", path: "/feeds/" + owner + "/" + topic, header: map[string]string{"Swarm-Deferred-Upload": "false"}},
		{name: "batch not hex", path: "/feeds/" + owner + "/" + topic, header: map[string]string{"Swarm-Postage-Batch-Id": "zz", "Swarm-Deferred-Upload": "false"}},
		{name: "pin malformed", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Pin", "x")},
		{name: "deferred malformed", path: "/feeds/" + owner + "/" + topic, header: map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id), "Swarm-Deferred-Upload": "x"}},
		{name: "act malformed", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Act", "x")},
		{name: "act without access control", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Act", "true"), noAccess: true},
		{name: "history malformed", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Act-History-Address", "zz")},
		{name: "level too high", path: "/feeds/" + owner + "/" + topic, header: directUpload(e.batch.id, "Swarm-Redundancy-Level", "5")},
		{name: "get", method: http.MethodGet, path: "/feeds/" + owner + "/" + topic},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := access
			if tc.noAccess {
				a = nil
			}
			env, bee := actEnv(t, e, newMemChunks(), a)
			method := tc.method
			if method == "" {
				method = http.MethodPost
			}
			req, err := http.NewRequestWithContext(t.Context(), method, env+tc.path, bytes.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if tc.inProcess {
				if resp.StatusCode != http.StatusCreated || bee.method != "" {
					t.Fatalf("got %d, bee %q; want 201 served in-process", resp.StatusCode, bee.method)
				}
				return
			}
			if bee.method != method || bee.path != tc.path {
				t.Fatalf("status %d, bee got %q %q, want %s %s", resp.StatusCode, bee.method, bee.path, method, tc.path)
			}
		})
	}
}
