// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
)

func getJSON(t *testing.T, method, url string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

// wantError checks that a response is bee's JSON error with this status and
// message.
func wantError(t *testing.T, resp *http.Response, body []byte, status int, message string) {
	t.Helper()
	var got struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("body %q: %v", body, err)
	}
	if resp.StatusCode != status || got.Code != status || got.Message != message {
		t.Fatalf("got %d %s, want %d %q", resp.StatusCode, body, status, message)
	}
}

// TestStampsInProcess checks GET /stamps, /stamps/{batch_id} and
// /stamps/{batch_id}/buckets against the node's stamping state, field by
// field as bee answers them, and that a chunk the envelope stamped shows up
// in the counts: the routes and the uploads share the node's issuers.
func TestStampsInProcess(t *testing.T) {
	b := usableBatch()
	b.value, b.price = 1000, 10 // (1000 - 0) * 5 s / 10 = 500 s left
	e := newStampingEnv(t, b)
	env, bee := stampEnv(t, &fakeChunks{}, e.stamping)
	id := hex.EncodeToString(b.id)

	ch, _ := cac.New([]byte("counted chunk"))
	if resp := postChunk(t, nil, env, ch.Data(), map[string]string{"Swarm-Postage-Batch-Id": id}); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /chunks: %d", resp.StatusCode)
	}

	want := map[string]any{
		"batchID":          id,
		"utilization":      float64(1),
		"utilizationRatio": float64(1) / 16,
		"usable":           true,
		"label":            "test",
		"depth":            float64(20),
		"amount":           "1000",
		"bucketDepth":      float64(16),
		"blockNumber":      float64(0),
		"immutableFlag":    false,
		"exists":           true,
		"batchTTL":         float64(500),
	}
	checkStamp := func(t *testing.T, got map[string]any) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("stamp has fields %v, want %v", got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("stamp %s = %v, want %v", k, got[k], v)
			}
		}
	}

	resp, body := getJSON(t, http.MethodGet, env+"/stamps")
	var list struct {
		Stamps []map[string]any `json:"stamps"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &list) != nil || len(list.Stamps) != 1 {
		t.Fatalf("GET /stamps: %d %s, want 200 with one stamp", resp.StatusCode, body)
	}
	checkStamp(t, list.Stamps[0])

	resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
	var one map[string]any
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &one) != nil {
		t.Fatalf("GET /stamps/{id}: %d %s", resp.StatusCode, body)
	}
	checkStamp(t, one)

	resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id+"/buckets")
	var buckets struct {
		Depth            uint8  `json:"depth"`
		BucketDepth      uint8  `json:"bucketDepth"`
		BucketUpperBound uint32 `json:"bucketUpperBound"`
		Buckets          []struct {
			BucketID   uint32 `json:"bucketID"`
			Collisions uint32 `json:"collisions"`
		} `json:"buckets"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &buckets) != nil {
		t.Fatalf("GET /stamps/{id}/buckets: %d", resp.StatusCode)
	}
	if buckets.Depth != 20 || buckets.BucketDepth != 16 || buckets.BucketUpperBound != 16 || len(buckets.Buckets) != 1<<16 {
		t.Fatalf("buckets: depth %d, bucket depth %d, upper bound %d, %d buckets", buckets.Depth, buckets.BucketDepth, buckets.BucketUpperBound, len(buckets.Buckets))
	}
	var used []uint32
	for i, bk := range buckets.Buckets {
		if bk.BucketID != uint32(i) {
			t.Fatalf("bucket %d has id %d", i, bk.BucketID)
		}
		if bk.Collisions != 0 {
			used = append(used, bk.Collisions)
		}
	}
	if len(used) != 1 || used[0] != 1 {
		t.Fatalf("buckets in use: %v, want one bucket with one stamp", used)
	}
	if v := resp.Header.Get("Content-Type"); v != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", v)
	}
	if bee.method != "" {
		t.Fatalf("bee api called: %s %s", bee.method, bee.path)
	}
}

// TestStampsBatchStates checks the answers for batches that aren't usable
// or known, and for a zero price (a TTL of -1, as bee gives).
func TestStampsBatchStates(t *testing.T) {
	notOnChain := usableBatch()
	notOnChain.onChain = false
	tooNew := usableBatch()
	tooNew.blockNumber = 95
	free := usableBatch() // price 0: never expires

	t.Run("not on chain", func(t *testing.T) {
		e := newStampingEnv(t, notOnChain)
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		id := hex.EncodeToString(notOnChain.id)
		resp, body := getJSON(t, http.MethodGet, env+"/stamps")
		if resp.StatusCode != http.StatusOK || string(bytes.TrimSpace(body)) != `{"stamps":[]}` {
			t.Fatalf("GET /stamps: %d %s, want an empty list", resp.StatusCode, body)
		}
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
		wantError(t, resp, body, http.StatusNotFound, "issuer does not exist")
		// The buckets route only looks at the issuer, as in bee.
		if resp, _ := getJSON(t, http.MethodGet, env+"/stamps/"+id+"/buckets"); resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /stamps/{id}/buckets: %d, want 200", resp.StatusCode)
		}
	})
	t.Run("too new", func(t *testing.T) {
		e := newStampingEnv(t, tooNew)
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		id := hex.EncodeToString(tooNew.id)
		resp, body := getJSON(t, http.MethodGet, env+"/stamps")
		var list struct {
			Stamps []struct {
				Usable bool `json:"usable"`
			} `json:"stamps"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &list) != nil || len(list.Stamps) != 1 || list.Stamps[0].Usable {
			t.Fatalf("GET /stamps: %d %s, want the batch, not usable", resp.StatusCode, body)
		}
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
		wantError(t, resp, body, http.StatusBadRequest, "batch not usable")
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id+"/buckets")
		wantError(t, resp, body, http.StatusBadRequest, "batch not usable")
	})
	t.Run("unknown issuer", func(t *testing.T) {
		e := newStampingEnv(t, usableBatch())
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		id := hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32))
		resp, body := getJSON(t, http.MethodGet, env+"/stamps/"+id)
		wantError(t, resp, body, http.StatusNotFound, "issuer does not exist")
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id+"/buckets")
		wantError(t, resp, body, http.StatusNotFound, "issuer does not exist")
	})
	t.Run("zero price", func(t *testing.T) {
		e := newStampingEnv(t, free)
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/stamps/"+hex.EncodeToString(free.id))
		var got struct {
			BatchTTL int64 `json:"batchTTL"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &got) != nil || got.BatchTTL != -1 {
			t.Fatalf("GET /stamps/{id}: %d %s, want batchTTL -1", resp.StatusCode, body)
		}
	})
}

// TestStampsUnavailable checks bee's answers when the node has no chain, the
// postage sync isn't done, or the batch store fails.
func TestStampsUnavailable(t *testing.T) {
	id := hex.EncodeToString(usableBatch().id)
	paths := []string{"/stamps", "/stamps/" + id, "/stamps/" + id + "/buckets"}

	tests := []struct {
		name    string
		setup   func(e *stampingEnv)
		status  int
		message string
	}{
		{"chain disabled", func(e *stampingEnv) { e.stamping.ChainEnabled = false }, http.StatusForbidden, "Chain is disabled. This endpoint is unavailable."},
		{"syncing", func(e *stampingEnv) { e.stamping.SyncStatus = func() (bool, error) { return false, nil } }, http.StatusServiceUnavailable, "syncing in progress"},
		{"sync failed", func(e *stampingEnv) {
			e.stamping.SyncStatus = func() (bool, error) { return false, errors.New("rpc down") }
		}, http.StatusServiceUnavailable, "syncing failed"},
	}
	for _, tc := range tests {
		for _, p := range paths {
			t.Run(tc.name+" "+p, func(t *testing.T) {
				e := newStampingEnv(t, usableBatch())
				tc.setup(e)
				env, bee := stampEnv(t, &fakeChunks{}, e.stamping)
				resp, body := getJSON(t, http.MethodGet, env+p)
				wantError(t, resp, body, tc.status, tc.message)
				if bee.method != "" {
					t.Fatalf("bee api called: %s %s", bee.method, bee.path)
				}
			})
		}
	}

	t.Run("exists check fails", func(t *testing.T) {
		b := usableBatch()
		b.existsErr = errors.New("batch store down")
		e := newStampingEnv(t, b)
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/stamps")
		wantError(t, resp, body, http.StatusInternalServerError, "unable to check batch")
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
		wantError(t, resp, body, http.StatusInternalServerError, "unable to check batch")
	})
	t.Run("batch lookup fails", func(t *testing.T) {
		b := usableBatch()
		b.getErr = errors.New("batch store down")
		e := newStampingEnv(t, b)
		env, _ := stampEnv(t, &fakeChunks{}, e.stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/stamps")
		wantError(t, resp, body, http.StatusInternalServerError, "unable to estimate batch expiration")
		resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
		wantError(t, resp, body, http.StatusInternalServerError, "unable to estimate batch expiration")
	})
}

// TestStampsFallBackToBee checks the /stamps and /batches requests the
// envelope leaves to bee: other methods, HEAD, malformed batch IDs, other paths, and no node.
func TestStampsFallBackToBee(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	id := hex.EncodeToString(usableBatch().id)

	tests := []struct {
		name, method, path string
		noNode             bool
	}{
		{"head", http.MethodHead, "/stamps", false},
		{"buy", http.MethodPost, "/stamps/1000/20", false},
		{"label, id not hex", http.MethodPatch, "/stamps/zz", false},
		{"batches, head", http.MethodHead, "/batches", false},
		{"batch, id too short", http.MethodGet, "/batches/" + id[2:], false},
		{"batches, no node", http.MethodGet, "/batches", true},
		{"top up", http.MethodPatch, "/stamps/topup/" + id + "/10", false},
		{"id not hex", http.MethodGet, "/stamps/zz", false},
		{"id too short", http.MethodGet, "/stamps/" + id[2:], false},
		{"buckets, id not hex", http.MethodGet, "/stamps/zz/buckets", false},
		{"trailing slash", http.MethodGet, "/stamps/", false},
		{"other subpath", http.MethodGet, "/stamps/" + id + "/other", false},
		{"no node", http.MethodGet, "/stamps", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := e.stamping
			if tc.noNode {
				st = nil
			}
			env, bee := stampEnv(t, &fakeChunks{}, st)
			resp, _ := getJSON(t, tc.method, env+tc.path)
			if resp.Header.Get("X-From-Bee") != "yes" || bee.method != tc.method || bee.path != tc.path {
				t.Fatalf("bee got %s %s (from bee %q), want %s %s", bee.method, bee.path, resp.Header.Get("X-From-Bee"), tc.method, tc.path)
			}
		})
	}
}

// FuzzStampsServedInProcess checks that the envelope only serves /stamps and
// /batches requests for a GET or a PATCH (the label update) with a batch ID
// of 32 bytes of hex, or none.
func FuzzStampsServedInProcess(f *testing.F) {
	id := hex.EncodeToString(usableBatch().id)
	f.Add(http.MethodGet, "")
	f.Add(http.MethodGet, id)
	f.Add(http.MethodGet, strings.ToUpper(id))
	f.Add(http.MethodGet, id[2:])
	f.Add(http.MethodGet, id+"00")
	f.Add(http.MethodGet, "zz")
	f.Add(http.MethodGet, "0x"+id[2:])
	f.Add(http.MethodHead, id)
	f.Add(http.MethodPatch, id)
	f.Add(http.MethodPatch, "zz")
	f.Add(http.MethodPost, id)

	api := &Api{stamping: &node.Stamping{}}
	f.Fuzz(func(t *testing.T, method, batchID string) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stamps", nil)
		r.Method = method
		r.SetPathValue("batch_id", batchID)
		if !api.stampsServedInProcess(r) {
			return
		}
		if method != http.MethodGet && method != http.MethodPatch {
			t.Fatalf("served a %q request", method)
		}
		if batchID == "" {
			return
		}
		if b, err := hex.DecodeString(batchID); err != nil || len(b) != 32 {
			t.Fatalf("served batch ID %q", batchID)
		}
	})
}
