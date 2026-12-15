// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"testing"
)

// stampFields are the fields of a stamp in GET /stamps and
// GET /stamps/{batch_id}.
var stampFields = []string{
	"amount", "batchID", "batchTTL", "blockNumber", "bucketDepth", "depth",
	"exists", "immutableFlag", "label", "usable", "utilization", "utilizationRatio",
}

// TestStamps checks the stamp reads for the node's batch BEE_BATCH_ID: it is
// listed in GET /stamps with exactly bee's fields, GET /stamps/{batch_id}
// gives the same batch, and GET /stamps/{batch_id}/buckets has one count per
// bucket. Other tests upload with the batch at the same time, so the counts
// themselves are not compared.
func TestStamps(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)

	resp := do(t, base, request{path: "/stamps"})
	var list struct {
		Stamps []map[string]any `json:"stamps"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &list) != nil {
		t.Fatalf("GET /stamps: status %d, body %s", resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
	var listed map[string]any
	for _, s := range list.Stamps {
		if s["batchID"] == b {
			listed = s
		}
	}
	if listed == nil {
		t.Fatalf("GET /stamps: batch %s not listed in %s", b, resp.body)
	}
	if got := keys(listed); strings.Join(got, ",") != strings.Join(stampFields, ",") {
		t.Fatalf("GET /stamps: stamp fields %v, want %v", got, stampFields)
	}
	if listed["exists"] != true || listed["usable"] != true {
		t.Fatalf("GET /stamps: batch exists %v, usable %v; want both true", listed["exists"], listed["usable"])
	}

	resp = do(t, base, request{path: "/stamps/" + b})
	var one map[string]any
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &one) != nil {
		t.Fatalf("GET /stamps/%s: status %d, body %s", b, resp.status, resp.body)
	}
	if got := keys(one); strings.Join(got, ",") != strings.Join(stampFields, ",") {
		t.Fatalf("GET /stamps/{batch_id}: fields %v, want %v", got, stampFields)
	}
	for _, k := range []string{"batchID", "amount", "depth", "bucketDepth", "blockNumber", "immutableFlag", "exists", "usable", "label"} {
		if one[k] != listed[k] {
			t.Fatalf("GET /stamps/{batch_id}: %s = %v, the list has %v", k, one[k], listed[k])
		}
	}

	resp = do(t, base, request{path: "/stamps/" + b + "/buckets"})
	var buckets struct {
		Depth            int `json:"depth"`
		BucketDepth      int `json:"bucketDepth"`
		BucketUpperBound int `json:"bucketUpperBound"`
		Buckets          []struct {
			BucketID   int `json:"bucketID"`
			Collisions int `json:"collisions"`
		} `json:"buckets"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &buckets) != nil {
		t.Fatalf("GET /stamps/%s/buckets: status %d", b, resp.status)
	}
	if float64(buckets.Depth) != listed["depth"] || float64(buckets.BucketDepth) != listed["bucketDepth"] {
		t.Fatalf("buckets: depth %d, bucket depth %d; the stamp has %v, %v", buckets.Depth, buckets.BucketDepth, listed["depth"], listed["bucketDepth"])
	}
	if buckets.BucketUpperBound != 1<<(buckets.Depth-buckets.BucketDepth) || len(buckets.Buckets) != 1<<buckets.BucketDepth {
		t.Fatalf("buckets: upper bound %d, %d buckets; want 2^(depth-bucketDepth) and 2^bucketDepth", buckets.BucketUpperBound, len(buckets.Buckets))
	}
	for i, bk := range buckets.Buckets {
		if bk.BucketID != i || bk.Collisions < 0 || bk.Collisions > buckets.BucketUpperBound {
			t.Fatalf("bucket %d: id %d, %d collisions", i, bk.BucketID, bk.Collisions)
		}
	}
}

// TestStampsErrors checks the answers to stamp reads that fail. They need no
// batch, but a node with a chain backend that has finished its postage sync.
func TestStampsErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	unknown := strings.Repeat("ab", 32)

	tests := []struct {
		name, method, path string
		wantStatus         int
		wantMessage        string
	}{
		{"unknown batch", http.MethodGet, "/stamps/" + unknown, http.StatusNotFound, "issuer does not exist"},
		{"unknown batch buckets", http.MethodGet, "/stamps/" + unknown + "/buckets", http.StatusNotFound, "issuer does not exist"},
		{"batch id not hex", http.MethodGet, "/stamps/zz", http.StatusBadRequest, "invalid path params"},
		{"batch id too short", http.MethodGet, "/stamps/abcd", http.StatusBadRequest, "invalid path params"},
		{"buckets, batch id not hex", http.MethodGet, "/stamps/zz/buckets", http.StatusBadRequest, "invalid path params"},
		{"delete stamps", http.MethodDelete, "/stamps", http.StatusMethodNotAllowed, "Method Not Allowed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: tc.method, path: tc.path})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.wantStatus || e.Code != tc.wantStatus || e.Message != tc.wantMessage {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.wantStatus, tc.wantMessage)
			}
		})
	}
}

func keys(m map[string]any) []string {
	k := make([]string, 0, len(m))
	for key := range m {
		k = append(k, key)
	}
	sort.Strings(k)
	return k
}
