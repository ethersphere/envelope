// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// testSOC is a single-owner chunk the test signs with a fresh key.
type testSOC struct {
	owner, id, sig string // hex, as in the /soc path and query
	wrapped        swarm.Chunk
	chunk          swarm.Chunk // the SOC itself
}

func newTestSOC(t *testing.T, payload string) testSOC {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	id := make([]byte, swarm.HashSize)
	copy(id, payload)
	ch, err := soc.New(id, wrapped).Sign(signer)
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(ch)
	if err != nil {
		t.Fatal(err)
	}
	return testSOC{
		owner:   hex.EncodeToString(owner.Bytes()),
		id:      hex.EncodeToString(id),
		sig:     hex.EncodeToString(s.Signature()),
		wrapped: wrapped,
		chunk:   ch,
	}
}

func (s testSOC) path() string { return "/soc/" + s.owner + "/" + s.id }

// TestSOCRoundTrip checks POST /soc and GET /soc: the reference is the SOC
// address, and reads return the payload with the signature header, or the
// wrapped chunk with Swarm-Only-Root-Chunk.
func TestSOCRoundTrip(t *testing.T) {
	t.Parallel()
	base := target(t)
	s := newTestSOC(t, "conformance soc "+base.Host)

	ref, resp := upload(t, base.String(), s.path()+"?sig="+s.sig, nil, string(s.wrapped.Data()))
	if ref != s.chunk.Address().String() {
		t.Fatalf("reference %s, want the SOC address %s", ref, s.chunk.Address())
	}
	wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")

	get := do(t, base, request{path: s.path()})
	if get.status != http.StatusOK || get.body != string(s.wrapped.Data()[swarm.SpanSize:]) {
		t.Fatalf("GET %s: status %d, body %q; want 200 and the payload", s.path(), get.status, get.body)
	}
	wantHeader(t, get, "Swarm-Soc-Signature", s.sig)
	wantHeader(t, get, "Content-Type", "application/octet-stream")
	if !containsToken(get.header.Values("Access-Control-Expose-Headers"), "Swarm-Soc-Signature") {
		t.Errorf("Access-Control-Expose-Headers = %q, want it to include Swarm-Soc-Signature", get.header.Values("Access-Control-Expose-Headers"))
	}

	root := do(t, base, request{path: s.path(), header: map[string]string{"Swarm-Only-Root-Chunk": "true"}})
	if root.status != http.StatusOK || root.body != string(s.wrapped.Data()) {
		t.Fatalf("GET %s (only root chunk): status %d, %d bytes; want 200 and the wrapped chunk", s.path(), root.status, len(root.body))
	}
	wantHeader(t, root, "Content-Length", strconv.Itoa(len(s.wrapped.Data())))
	wantHeader(t, root, "Swarm-Soc-Signature", s.sig)

	ch := do(t, base, request{path: "/chunks/" + ref})
	if ch.status != http.StatusOK || ch.body != string(s.chunk.Data()) {
		t.Fatalf("GET /chunks/<soc>: status %d, %d bytes; want 200 and the SOC data", ch.status, len(ch.body))
	}
}

// TestSOCErrors checks bee's answers to SOC requests that fail before
// anything is stored. The cases without a batch need no BEE_BATCH_ID.
func TestSOCErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	s := newTestSOC(t, "conformance soc errors")
	other := newTestSOC(t, "conformance soc other")

	tests := []struct {
		name, method, path string
		needsBatch         bool
		body               string
		wantStatus         int
		wantMessage        string
	}{
		{"get missing", http.MethodGet, s.path(), false, "", http.StatusNotFound, "requested chunk cannot be retrieved"},
		{"get invalid owner", http.MethodGet, "/soc/zz/" + s.id, false, "", http.StatusBadRequest, "invalid path params"},
		{"post without batch", http.MethodPost, s.path() + "?sig=" + s.sig, false, string(s.wrapped.Data()), http.StatusBadRequest, "Either 'Swarm-Postage-Stamp' or 'Swarm-Postage-Batch-Id' header must be set in the request"},
		{"post without sig", http.MethodPost, s.path(), false, string(s.wrapped.Data()), http.StatusBadRequest, "invalid query params"},
		{"post signature of other data", http.MethodPost, s.path() + "?sig=" + other.sig, true, string(s.wrapped.Data()), http.StatusUnauthorized, "invalid chunk"},
		{"post short body", http.MethodPost, s.path() + "?sig=" + s.sig, true, "short", http.StatusBadRequest, "short chunk data"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			header := map[string]string{}
			if tc.needsBatch {
				header["Swarm-Postage-Batch-Id"] = batch(t)
				header["Swarm-Deferred-Upload"] = "true"
			}
			resp := do(t, base, request{method: tc.method, path: tc.path, header: header, body: tc.body})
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

// TestSOCDirectUpload checks POST /soc without a tag, pin or deferred mode:
// the node stamps the SOC with BEE_BATCH_ID and pushes it directly. The node
// must be able to push (see canPush). The second upload of the same SOC reuses
// its stamp index.
func TestSOCDirectUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	canPush(t, base.String())
	s := newTestSOC(t, "conformance direct soc "+base.Host)

	for range 2 {
		resp := do(t, base, request{
			method: http.MethodPost,
			path:   s.path() + "?sig=" + s.sig,
			header: map[string]string{"Swarm-Postage-Batch-Id": b},
			body:   string(s.wrapped.Data()),
		})
		if resp.status != http.StatusCreated {
			t.Fatalf("POST /soc: status %d, body %s", resp.status, resp.body)
		}
		var r struct {
			Reference string `json:"reference"`
		}
		if err := json.Unmarshal([]byte(resp.body), &r); err != nil || r.Reference != s.chunk.Address().String() {
			t.Fatalf("POST /soc: body %s, want reference %s", resp.body, s.chunk.Address())
		}
		wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
		wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
		wantHeader(t, resp, "Swarm-Tag", "")
	}

	ch := do(t, base, request{path: "/chunks/" + s.chunk.Address().String()})
	if ch.status != http.StatusOK || ch.body != string(s.chunk.Data()) {
		t.Fatalf("GET /chunks/<soc>: status %d, %d bytes; want 200 and the SOC data", ch.status, len(ch.body))
	}
}

// TestSOCDirectUploadErrors checks the answers to direct POST /soc uploads
// that fail before anything is pushed. They need no peers; the cases that use
// the test batch need BEE_BATCH_ID.
func TestSOCDirectUploadErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	s := newTestSOC(t, "conformance direct soc errors")
	other := newTestSOC(t, "conformance direct soc other")

	tests := []struct {
		name        string
		batch       func(t *testing.T) string
		sig, body   string
		wantStatus  int
		wantMessage string
	}{
		{"unknown batch", func(*testing.T) string { return strings.Repeat("ab", 32) }, s.sig, string(s.wrapped.Data()), http.StatusNotFound, "batch with id not found"},
		{"signature of other data", batch, other.sig, string(s.wrapped.Data()), http.StatusUnauthorized, "invalid chunk"},
		{"short body", batch, s.sig, "short", http.StatusBadRequest, "short chunk data"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{
				method: http.MethodPost,
				path:   s.path() + "?sig=" + tc.sig,
				header: map[string]string{"Swarm-Postage-Batch-Id": tc.batch(t)},
				body:   tc.body,
			})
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

// containsToken reports whether a comma-separated header value lists tok.
func containsToken(values []string, tok string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.TrimSpace(part) == tok {
				return true
			}
		}
	}
	return false
}
