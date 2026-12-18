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
	"math/big"
	"net/http"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	batchstoremock "github.com/ethersphere/bee/v2/pkg/postage/batchstore/mock"
)

// fullBatch is a batch with every field bee returns in /batches set.
func fullBatch() *postage.Batch {
	return &postage.Batch{
		ID:          usableBatch().id,
		Value:       big.NewInt(1000),
		Start:       7,
		Owner:       bytes.Repeat([]byte{0x0e}, 20),
		Depth:       20,
		BucketDepth: 16,
		Immutable:   true,
	}
}

// withBatches returns a copy of the env's stamping state with another batch
// store, at chain price 10.
func withBatches(e *stampingEnv, opts ...batchstoremock.Option) *stampingEnv {
	opts = append([]batchstoremock.Option{batchstoremock.WithChainState(&postage.ChainState{
		Block: 100, TotalAmount: big.NewInt(0), CurrentPrice: big.NewInt(10),
	})}, opts...)
	st := *e.stamping
	batches := batchstoremock.New(opts...)
	st.Batches = batches
	c := *e
	c.batches = batches
	c.stamping = &st
	return &c
}

// failingIterate is a batch store whose Iterate fails.
type failingIterate struct{ node.BatchReader }

func (failingIterate) Iterate(func(*postage.Batch) (bool, error)) error {
	return errors.New("batch store down")
}

// TestBatchesInProcess checks GET /batches and GET /batches/{batch_id}: every
// field as bee gives it, for any batch in the batch store, without bee, and
// with no chain or sync check, as in bee.
func TestBatchesInProcess(t *testing.T) {
	e := withBatches(newStampingEnv(t, usableBatch()), batchstoremock.WithBatch(fullBatch()))
	id := hex.EncodeToString(usableBatch().id)
	want := map[string]any{
		"batchID":     id,
		"value":       "1000",
		"start":       float64(7),
		"owner":       strings.Repeat("0e", 20),
		"depth":       float64(20),
		"bucketDepth": float64(16),
		"immutable":   true,
		"batchTTL":    float64(500), // (1000 - 0) * 5 s / 10
	}
	check := func(t *testing.T, got map[string]any) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("batch has fields %v, want %v", got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("batch %s = %v, want %v", k, got[k], v)
			}
		}
	}

	for _, state := range []struct {
		name         string
		chainEnabled bool
		synced       bool
	}{{"chain", true, true}, {"no chain", false, true}, {"syncing", true, false}} {
		t.Run(state.name, func(t *testing.T) {
			st := *e.stamping
			if !state.chainEnabled {
				st.Contract = nil
			}
			st.SyncStatus = func() (bool, error) { return state.synced, nil }
			env, bee := stampEnv(t, nil, &st)

			resp, body := getJSON(t, http.MethodGet, env+"/batches")
			var list struct {
				Batches []map[string]any `json:"batches"`
			}
			if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &list) != nil || len(list.Batches) != 1 {
				t.Fatalf("GET /batches: %d %s, want 200 with one batch", resp.StatusCode, body)
			}
			check(t, list.Batches[0])

			resp, body = getJSON(t, http.MethodGet, env+"/batches/"+id)
			var one map[string]any
			if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &one) != nil {
				t.Fatalf("GET /batches/{id}: %d %s", resp.StatusCode, body)
			}
			check(t, one)
			if bee.method != "" {
				t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
			}
		})
	}
}

// TestBatchesErrors checks bee's answers for an empty batch store, an
// unknown batch and batch store errors.
func TestBatchesErrors(t *testing.T) {
	base := newStampingEnv(t, usableBatch())

	t.Run("empty", func(t *testing.T) {
		env, _ := stampEnv(t, nil, withBatches(base).stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/batches")
		if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"batches":[]}` {
			t.Fatalf("GET /batches: %d %s, want 200 {\"batches\":[]}", resp.StatusCode, body)
		}
	})
	t.Run("unknown batch", func(t *testing.T) {
		env, _ := stampEnv(t, nil, withBatches(base, batchstoremock.WithBatch(fullBatch())).stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/batches/"+strings.Repeat("cc", 32))
		wantError(t, resp, body, http.StatusNotFound, "batch not found")
	})
	t.Run("get fails", func(t *testing.T) {
		env, _ := stampEnv(t, nil, withBatches(base, batchstoremock.WithBatch(fullBatch()), batchstoremock.WithGetErr(errors.New("down"), 0)).stamping)
		resp, body := getJSON(t, http.MethodGet, env+"/batches/"+hex.EncodeToString(usableBatch().id))
		wantError(t, resp, body, http.StatusInternalServerError, "unable to get batch")
	})
	t.Run("iterate fails", func(t *testing.T) {
		st := *base.stamping
		st.Batches = failingIterate{st.Batches}
		env, _ := stampEnv(t, nil, &st)
		resp, body := getJSON(t, http.MethodGet, env+"/batches")
		wantError(t, resp, body, http.StatusInternalServerError, "unable to iterate all batches")
	})
}

// patchLabel sends PATCH /stamps/{id} with body.
func patchLabel(t *testing.T, env, id, body string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPatch, env+"/stamps/"+id, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

// TestStampLabelInProcess checks PATCH /stamps/{batch_id}: bee's 200, the new
// label in GET /stamps/{batch_id} and saved in the store, without bee.
func TestStampLabelInProcess(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	env, bee := stampEnv(t, nil, e.stamping)
	id := hex.EncodeToString(e.batch.id)

	resp, body := patchLabel(t, env, id, `{"label":"renamed"}`)
	wantError(t, resp, body, http.StatusOK, "OK")
	resp, body = getJSON(t, http.MethodGet, env+"/stamps/"+id)
	var got struct {
		Label string `json:"label"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &got) != nil || got.Label != "renamed" {
		t.Fatalf("GET /stamps/{id}: %d %s, want label renamed", resp.StatusCode, body)
	}
	if bee.method != "" {
		t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
	}

	// Saved at once, as bee does: a fresh issuer service on the same store
	// has the label without closing the first one.
	reopened, err := postage.NewService(log.Noop, e.stamps, e.batches, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	issuer, _, err := reopened.GetStampIssuer(e.batch.id)
	if err != nil || issuer.Label() != "renamed" {
		t.Fatalf("saved issuer label = %q (%v), want renamed", issuer.Label(), err)
	}
}

// TestStampLabelErrors checks bee's answers to label updates that change
// nothing, in bee's order: chain, sync, body, label, issuer.
func TestStampLabelErrors(t *testing.T) {
	id := hex.EncodeToString(usableBatch().id)
	tests := []struct {
		name    string
		modify  func(e *stampingEnv)
		id      string
		body    string
		status  int
		message string
	}{
		{"not json", nil, id, `{label`, http.StatusBadRequest, "invalid request body"},
		{"empty body", nil, id, ``, http.StatusBadRequest, "invalid request body"},
		{"label not a string", nil, id, `{"label":1}`, http.StatusBadRequest, "invalid request body"},
		{"no label", nil, id, `{}`, http.StatusBadRequest, "label is required"},
		{"blank label", nil, id, `{"label":"  "}`, http.StatusBadRequest, "label is required"},
		{"unknown batch", nil, strings.Repeat("cc", 32), `{"label":"x"}`, http.StatusNotFound, "issuer does not exist"},
		{"no chain", func(e *stampingEnv) { e.stamping.Contract = nil }, id, `{label`, http.StatusForbidden, "Chain is disabled. This endpoint is unavailable."},
		{"syncing", func(e *stampingEnv) { e.stamping.SyncStatus = func() (bool, error) { return false, nil } }, id, `{label`, http.StatusServiceUnavailable, "syncing in progress"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			if tc.modify != nil {
				tc.modify(e)
			}
			env, bee := stampEnv(t, nil, e.stamping)
			resp, body := patchLabel(t, env, tc.id, tc.body)
			wantError(t, resp, body, tc.status, tc.message)
			if bee.method != "" {
				t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
			}
			if issuer, _, err := e.stamping.Issuers.GetStampIssuer(e.batch.id); err != nil || issuer.Label() != "test" {
				t.Fatalf("label = %q (%v), want it unchanged", issuer.Label(), err)
			}
		})
	}
}
