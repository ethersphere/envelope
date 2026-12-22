// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	contractmock "github.com/ethersphere/bee/v2/pkg/postage/postagecontract/mock"
	"github.com/ethersphere/bee/v2/pkg/transaction"
	"golang.org/x/sync/semaphore"
)

// TestV1RoutesInProcess checks that the routes the envelope serves itself
// are served under /v1 too, as bee serves each route at both paths, and that
// a /v1 request the envelope leaves to bee reaches bee with its /v1 path.
func TestV1RoutesInProcess(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	// A batch write while bee holds the node's write lock: the envelope
	// answers 429 itself, which shows the route is its own.
	writes := semaphore.NewWeighted(1)
	e.stamping.Contract = &node.PostageContract{
		Client:         contractmock.New(),
		MinFeePriority: transaction.FeePriorityLow, MaxFeePriority: transaction.FeePriorityAggressive,
		Writes: writes,
	}
	if !writes.TryAcquire(1) {
		t.Fatal("lock already held")
	}
	defer writes.Release(1)

	ch, _ := cac.New([]byte("v1 chunk"))
	s := newTestSOC(t, "v1 soc")
	chunks := &fakeChunks{chunks: map[string][]byte{
		ch.Address().String():      ch.Data(),
		s.chunk.Address().String(): s.chunk.Data(),
	}}
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	env := httptest.NewServer((&Api{beeURL: beeURL, chunks: chunks, stamping: e.stamping, batches: newBatchWrites(e.stamping)}).newRouter())
	t.Cleanup(env.Close)

	id := hex.EncodeToString(e.batch.id)
	batch := http.Header{"Swarm-Postage-Batch-Id": {id}}
	tests := []struct {
		name, method, path string
		header             http.Header
		body               string
		status             int
	}{
		{"chunk get", http.MethodGet, "/v1/chunks/" + ch.Address().String(), nil, "", http.StatusOK},
		{"soc get", http.MethodGet, "/v1/soc/" + s.owner + "/" + s.id, nil, "", http.StatusOK},
		{"feed get", http.MethodGet, "/v1/feeds/" + beeFeedOwner + "/" + beeFeedTopic, nil, "", http.StatusNotFound},
		{"chunk upload", http.MethodPost, "/v1/chunks", batch, string(ch.Data()), http.StatusCreated},
		{"stamp signing", http.MethodPost, "/v1/envelope/" + strings.Repeat("ab", 32), batch, "", http.StatusCreated},
		{"stamps", http.MethodGet, "/v1/stamps", nil, "", http.StatusOK},
		{"stamp", http.MethodGet, "/v1/stamps/" + id, nil, "", http.StatusOK},
		{"buckets", http.MethodGet, "/v1/stamps/" + id + "/buckets", nil, "", http.StatusOK},
		{"label", http.MethodPatch, "/v1/stamps/" + id, nil, `{"label":"v1"}`, http.StatusOK},
		{"batches", http.MethodGet, "/v1/batches", nil, "", http.StatusOK},
		{"batch", http.MethodGet, "/v1/batches/" + strings.Repeat("cc", 32), nil, "", http.StatusNotFound},
		{"buy", http.MethodPost, "/v1/stamps/1000/20", nil, "", http.StatusTooManyRequests},
		{"top up", http.MethodPatch, "/v1/stamps/topup/" + id + "/10", nil, "", http.StatusTooManyRequests},
		{"dilute", http.MethodPatch, "/v1/stamps/dilute/" + id + "/21", nil, "", http.StatusTooManyRequests},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			*bee = fakeBee{}
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, env.URL+tc.path, bytes.NewReader([]byte(tc.body)))
			for k, v := range tc.header {
				req.Header[k] = v
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.status || bee.method != "" {
				t.Fatalf("got %d (bee got %q %q), want the envelope's %d", resp.StatusCode, bee.method, bee.path, tc.status)
			}
		})
	}

	t.Run("fallback keeps /v1", func(t *testing.T) {
		*bee = fakeBee{}
		resp, _ := getJSON(t, http.MethodGet, env.URL+"/v1/stamps/zz")
		if resp.Header.Get("X-From-Bee") != "yes" || bee.path != "/v1/stamps/zz" {
			t.Fatalf("bee got %q (from bee %q), want /v1/stamps/zz", bee.path, resp.Header.Get("X-From-Bee"))
		}
	})
}
