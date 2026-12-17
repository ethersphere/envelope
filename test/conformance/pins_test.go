// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
)

// pinCheck is one line of GET /pins/check.
type pinCheck struct {
	Reference string `json:"reference"`
	Total     int    `json:"total"`
	Missing   int    `json:"missing"`
	Invalid   int    `json:"invalid"`
}

// TestPins checks the pin lifecycle of content the node stores: not pinned
// (404); POST pins it (201), and again (200); it is listed, read back, and
// checked whole; DELETE unpins it (200), and again (404). Pins are the
// node's, and other tests pin too, so the list is checked to contain this
// pin, not to be only it.
func TestPins(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, _ := upload(t, base.String(), "/bytes", nil, "pinned by the conformance suite "+rand.Text())
	path := "/pins/" + ref

	if resp := do(t, base, request{path: path}); resp.status != http.StatusNotFound {
		t.Fatalf("GET %s before pinning: status %d, body %s; want 404", path, resp.status, resp.body)
	}
	wantStatusMessage(t, do(t, base, request{method: http.MethodPost, path: path}), http.StatusCreated, "Created")
	wantStatusMessage(t, do(t, base, request{method: http.MethodPost, path: path}), http.StatusOK, "OK")

	resp := do(t, base, request{path: path})
	var pin struct {
		Reference string `json:"reference"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &pin) != nil || pin.Reference != ref {
		t.Fatalf("GET %s: status %d, body %s; want 200 naming the reference", path, resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")

	resp = do(t, base, request{path: "/pins"})
	var list struct {
		References []string `json:"references"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &list) != nil || !slices.Contains(list.References, ref) {
		t.Fatalf("GET /pins: status %d, body %s; want 200 listing %s", resp.status, resp.body, ref)
	}

	resp = do(t, base, request{path: "/pins/check?ref=" + ref})
	var check pinCheck
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &check) != nil ||
		check != (pinCheck{Reference: ref, Total: 1}) {
		t.Fatalf("GET /pins/check?ref=: status %d, body %s; want 200, one chunk, none missing or invalid", resp.status, resp.body)
	}

	// Without ref, every pin of the node, one JSON object per line.
	resp = do(t, base, request{path: "/pins/check"})
	if resp.status != http.StatusOK {
		t.Fatalf("GET /pins/check: status %d, body %s", resp.status, resp.body)
	}
	found := false
	for line := range strings.Lines(resp.body) {
		var c pinCheck
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			t.Fatalf("GET /pins/check: line %q: %v", line, err)
		}
		found = found || c.Reference == ref
	}
	if !found {
		t.Fatalf("GET /pins/check: %s not in %s", ref, resp.body)
	}

	wantStatusMessage(t, do(t, base, request{method: http.MethodDelete, path: path}), http.StatusOK, "OK")
	wantStatusMessage(t, do(t, base, request{method: http.MethodDelete, path: path}), http.StatusNotFound, "Not Found")
	if resp := do(t, base, request{path: path}); resp.status != http.StatusNotFound {
		t.Fatalf("GET %s after unpinning: status %d, body %s; want 404", path, resp.status, resp.body)
	}
}

// TestPinErrors checks the pin routes' answers to a malformed reference
// (400) and to pinning content the node doesn't have: bee fails to collect
// it (500).
func TestPinErrors(t *testing.T) {
	t.Parallel()
	base := target(t)

	absent := make([]byte, 32)
	if _, err := rand.Read(absent); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		req     request
		status  int
		message string
	}{
		{"pin not hex", request{method: http.MethodPost, path: "/pins/xyz"}, http.StatusBadRequest, "invalid path params"},
		{"get not hex", request{path: "/pins/xyz"}, http.StatusBadRequest, "invalid path params"},
		{"unpin not hex", request{method: http.MethodDelete, path: "/pins/xyz"}, http.StatusBadRequest, "invalid path params"},
		{"check not hex", request{path: "/pins/check?ref=xyz"}, http.StatusBadRequest, "invalid query params"},
		{"pin absent content", request{method: http.MethodPost, path: "/pins/" + hex.EncodeToString(absent)}, http.StatusInternalServerError, "pin collection failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			wantStatusMessage(t, do(t, base, tc.req), tc.status, tc.message)
		})
	}
}
