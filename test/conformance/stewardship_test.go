// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// isRetrievable asks GET /stewardship/{ref} and returns the answer.
func isRetrievable(t *testing.T, base, ref string, header map[string]string) bool {
	t.Helper()
	resp := do(t, mustURL(t, base), request{path: "/stewardship/" + ref, header: header})
	var r struct {
		IsRetrievable *bool `json:"isRetrievable"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &r) != nil || r.IsRetrievable == nil {
		t.Fatalf("GET /stewardship/%s: status %d, body %s", ref, resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
	return *r.IsRetrievable
}

// TestStewardshipCheck checks GET /stewardship/{address}, which retrieves
// every chunk under the reference from the network only. A node without
// peers can retrieve nothing, so an unknown reference is not retrievable,
// and, with BEE_BATCH_ID, neither is content the node holds itself.
func TestStewardshipCheck(t *testing.T) {
	t.Parallel()
	base := target(t)

	t.Run("unknown reference", func(t *testing.T) {
		t.Parallel()
		skipWithPeers(t, base.String())
		for _, level := range []string{"", "0", "4"} {
			header := map[string]string{}
			if level != "" {
				header["Swarm-Redundancy-Level"] = level
			}
			if isRetrievable(t, base.String(), strings.Repeat("ab", 32), header) {
				t.Fatalf("an unknown reference is retrievable (level %q)", level)
			}
		}
	})

	t.Run("local content", func(t *testing.T) {
		t.Parallel()
		skipWithPeers(t, base.String())
		ref, _ := upload(t, base.String(), "/bytes", nil, "conformance stewardship "+base.Host)
		if got := do(t, base, request{path: "/bytes/" + ref}); got.status != http.StatusOK {
			t.Fatalf("GET /bytes: status %d, want the upload readable locally", got.status)
		}
		if isRetrievable(t, base.String(), ref, nil) {
			t.Fatal("content only in the local store is retrievable; the check must ask the network only")
		}
	})
}

// skipWithPeers skips the test on a node that has peers or stores what
// it is pushed (a full node): there the answers below depend on the network.
func skipWithPeers(t *testing.T, base string) {
	t.Helper()
	u := mustURL(t, base)
	var topo struct {
		Connected int `json:"connected"`
	}
	if resp := do(t, u, request{path: "/topology"}); resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &topo) != nil {
		t.Fatalf("GET /topology: status %d, body %s", resp.status, resp.body)
	}
	if topo.Connected > 0 {
		t.Skip("node with peers: retrievability depends on the network")
	}
}

// TestStewardshipErrors checks bee's answers to stewardship requests that
// fail before or while the content is read. The cases with the test batch
// need BEE_BATCH_ID.
func TestStewardshipErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref := strings.Repeat("ab", 32)

	tests := []struct {
		name, method string
		header       map[string]string
		needsBatch   bool
		wantStatus   int
		wantMessage  string
	}{
		{"get level too high", http.MethodGet, map[string]string{"Swarm-Redundancy-Level": "5"}, false, http.StatusBadRequest, "invalid header params"},
		{"put without batch", http.MethodPut, nil, false, http.StatusBadRequest, "invalid header params"},
		{"put batch not hex", http.MethodPut, map[string]string{"Swarm-Postage-Batch-Id": "zz"}, false, http.StatusBadRequest, "invalid header params"},
		{"put unknown batch", http.MethodPut, map[string]string{"Swarm-Postage-Batch-Id": strings.Repeat("cd", 32)}, false, http.StatusNotFound, "batch with id not found"},
		{"put level too high", http.MethodPut, map[string]string{"Swarm-Postage-Batch-Id": strings.Repeat("cd", 32), "Swarm-Redundancy-Level": "9"}, false, http.StatusBadRequest, "invalid header params"},
		{"put content not found", http.MethodPut, map[string]string{"Swarm-Redundancy-Level": "0"}, true, http.StatusInternalServerError, "re-upload failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			header := map[string]string{}
			for k, v := range tc.header {
				header[k] = v
			}
			if tc.needsBatch {
				header["Swarm-Postage-Batch-Id"] = batch(t)
				skipWithPeers(t, base.String())
			}
			resp := do(t, base, request{method: tc.method, path: "/stewardship/" + ref, header: header})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil || resp.status != tc.wantStatus || e.Code != tc.wantStatus || e.Message != tc.wantMessage {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.wantStatus, tc.wantMessage)
			}
		})
	}
}

// TestStewardshipReupload checks PUT /stewardship/{address} on content the
// node holds: every chunk is stamped with BEE_BATCH_ID and pushed again. The
// node must be able to push (see canPush).
func TestStewardshipReupload(t *testing.T) {
	t.Parallel()
	base := target(t)
	canPush(t, base.String())
	ref, _ := upload(t, base.String(), "/bytes", nil, "conformance reupload "+base.Host)
	resp := do(t, base, request{method: http.MethodPut, path: "/stewardship/" + ref, header: map[string]string{"Swarm-Postage-Batch-Id": batch(t)}})
	var e apiError
	if err := json.Unmarshal([]byte(resp.body), &e); err != nil || resp.status != http.StatusOK || e.Code != http.StatusOK || e.Message != "OK" {
		t.Fatalf("PUT /stewardship: got %d %s, want 200 OK", resp.status, resp.body)
	}
}

// TestStewardshipReuploadByCID checks PUT /stewardship/{address} with a CID
// in place of the hex reference: bee resolves it and re-uploads the content
// at the reference it holds.
func TestStewardshipReuploadByCID(t *testing.T) {
	t.Parallel()
	base := target(t)
	canPush(t, base.String())
	ref, _ := upload(t, base.String(), "/bytes", nil, "conformance reupload by cid "+base.Host)
	resp := do(t, base, request{method: http.MethodPut, path: "/stewardship/" + refCID(t, ref, swarmManifestCodec), header: map[string]string{"Swarm-Postage-Batch-Id": batch(t)}})
	var e apiError
	if err := json.Unmarshal([]byte(resp.body), &e); err != nil || resp.status != http.StatusOK || e.Code != http.StatusOK || e.Message != "OK" {
		t.Fatalf("PUT /stewardship by CID: got %d %s, want 200 OK", resp.status, resp.body)
	}
}
