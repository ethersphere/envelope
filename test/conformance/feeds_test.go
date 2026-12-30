// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/feeds"
	"github.com/ethersphere/envelope/pkg/feeds/sequence"
)

// testFeed is a sequence feed of a fresh owner and topic.
type testFeed struct {
	signer crypto.Signer
	owner  string
	topic  []byte
}

func newTestFeed(t *testing.T) testFeed {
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
	topic := make([]byte, swarm.HashSize)
	if _, err := rand.Read(topic); err != nil {
		t.Fatal(err)
	}
	return testFeed{signer: signer, owner: hex.EncodeToString(owner.Bytes()), topic: topic}
}

// path is the feed's GET /feeds path.
func (f testFeed) path() string {
	return "/feeds/" + f.owner + "/" + hex.EncodeToString(f.topic)
}

// update uploads update index of the feed, a SOC wrapping a chunk of payload
// (a v2 update), and returns the wrapped chunk and the SOC's signature.
func (f testFeed) update(t *testing.T, base string, index uint64, payload string) (swarm.Chunk, string) {
	t.Helper()
	wrapped, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return wrapped, f.updateWrapping(t, base, index, wrapped)
}

// updateWrapping uploads update index of the feed, a SOC wrapping the chunk
// wrapped (a v2 update), and returns the SOC's signature.
func (f testFeed) updateWrapping(t *testing.T, base string, index uint64, wrapped swarm.Chunk) string {
	t.Helper()
	id, err := feeds.Id(f.topic, sequence.NewIndex(index))
	if err != nil {
		t.Fatal(err)
	}
	signed, err := soc.New(id, wrapped).Sign(f.signer)
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(signed)
	if err != nil {
		t.Fatal(err)
	}
	sig := hex.EncodeToString(s.Signature())
	upload(t, base, "/soc/"+f.owner+"/"+hex.EncodeToString(id)+"?sig="+sig, nil, string(wrapped.Data()))
	return sig
}

// TestFeedLookup checks GET /feeds/{owner}/{topic} on a sequence feed: the
// latest update's payload, with its index, the next index, the resolved
// version (v2: the update wraps a chunk), the update's SOC signature and the
// wrapped chunk's address as ETag. A later update is found once uploaded;
// a lookup starting after the last update, or on a feed without updates, is
// a 404.
func TestFeedLookup(t *testing.T) {
	t.Parallel()
	skipOwnUploads(t)
	base := target(t)
	f := newTestFeed(t)

	if resp := do(t, base, request{path: f.path()}); resp.status != http.StatusNotFound {
		t.Fatalf("GET %s without updates: status %d, body %s; want 404", f.path(), resp.status, resp.body)
	}

	for index, payload := range []string{"update zero", "update one"} {
		wrapped, sig := f.update(t, base.String(), uint64(index), payload)
		resp := do(t, base, request{path: f.path()})
		if resp.status != http.StatusOK || resp.body != payload {
			t.Fatalf("GET %s after update %d: status %d, body %q; want 200 and %q", f.path(), index, resp.status, resp.body, payload)
		}
		wantHeader(t, resp, "Swarm-Feed-Index", fmt.Sprintf("%016x", index))
		wantHeader(t, resp, "Swarm-Feed-Index-Next", fmt.Sprintf("%016x", index+1))
		wantHeader(t, resp, "Swarm-Feed-Resolved-Version", "v2")
		wantHeader(t, resp, "Swarm-Soc-Signature", sig)
		wantHeader(t, resp, "ETag", `"`+wrapped.Address().String()+`"`)
		wantHeader(t, resp, "Content-Type", "application/octet-stream")
		if got, want := resp.header.Values("Access-Control-Expose-Headers"), []string{"Swarm-Feed-Index", "Swarm-Feed-Index-Next", "Swarm-Soc-Signature", "Content-Disposition"}; !slices.Equal(got, want) {
			t.Errorf("Access-Control-Expose-Headers = %q, want %q", got, want)
		}
	}

	// after names the index the lookup starts from.
	if resp := do(t, base, request{path: f.path() + "?after=1"}); resp.status != http.StatusOK || resp.body != "update one" {
		t.Fatalf("GET %s?after=1: status %d, body %q; want the update at 1", f.path(), resp.status, resp.body)
	}
	wantStatusMessage(t, do(t, base, request{path: f.path() + "?after=5"}), http.StatusNotFound, "lookup at failed")
}

// TestFeedLookupErrors checks GET /feeds answers to malformed parameters.
// Bee ignores a malformed at.
func TestFeedLookupErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	f := newTestFeed(t)
	topic := hex.EncodeToString(f.topic)

	for _, tc := range []struct {
		name    string
		path    string
		status  int
		message string
	}{
		{"owner not hex", "/feeds/xyz/" + topic, http.StatusBadRequest, "invalid path params"},
		{"topic not hex", "/feeds/" + f.owner + "/xyz", http.StatusBadRequest, "invalid path params"},
		{"after not a number", f.path() + "?after=abc", http.StatusBadRequest, "invalid query params"},
		{"at not a number", f.path() + "?at=abc", http.StatusNotFound, "lookup at failed"},
		{"no updates", f.path(), http.StatusNotFound, "lookup at failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			wantStatusMessage(t, do(t, base, request{path: tc.path}), tc.status, tc.message)
		})
	}
}

// TestFeedManifestPost checks POST /feeds/{owner}/{topic}: the reference
// bee's own test expects for its owner and topic, with no Swarm-Tag and no
// ETag, as bee answers. Then a website behind a feed: a file uploaded with
// POST /bzz, a feed update wrapping its manifest's root chunk, and the feed
// manifest POST /feeds makes for that feed, which GET /bzz follows to the
// file, with bee's feed headers.
func TestFeedManifestPost(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, resp := upload(t, base.String(), "/feeds/8d3766440f0d7b949a5e32995d09619a7f86e632/aabbcc", nil, "")
	if want := "891a1d1c8436c792d02fc2e8883fef7ab387eaeaacd25aa9f518be7be7856d54"; ref != want {
		t.Fatalf("reference = %s, want %s (bee's TestFeed_Post)", ref, want)
	}
	wantHeader(t, resp, "Swarm-Tag", "")
	wantHeader(t, resp, "Etag", "")

	site, _ := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Content-Type": "text/plain"}, bzzFileBody)
	root := do(t, base, request{path: "/chunks/" + site})
	if root.status != http.StatusOK {
		t.Fatalf("GET /chunks/%s: status %d", site, root.status)
	}
	wrapped, err := cac.NewWithDataSpan([]byte(root.body))
	if err != nil || wrapped.Address().String() != site {
		t.Fatalf("root chunk of %s: %v, address %v", site, err, wrapped)
	}
	f := newTestFeed(t)
	f.updateWrapping(t, base.String(), 0, wrapped)
	feedRef, _ := upload(t, base.String(), f.path(), nil, "")

	got := do(t, base, request{path: "/bzz/" + feedRef + "/"})
	if got.status != http.StatusOK || got.body != bzzFileBody {
		t.Fatalf("GET /bzz/<feed manifest>/: status %d, body %q; want 200, %q", got.status, got.body, bzzFileBody)
	}
	wantHeader(t, got, "Swarm-Feed-Index", "0000000000000000")
	wantHeader(t, got, "Swarm-Feed-Resolved-Version", "v2")
}

// TestFeedManifestPostErrors checks bee's answers to POST /feeds requests it
// refuses before uploading: an unknown batch, and a body declared over a
// chunk with its span.
func TestFeedManifestPostErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	f := newTestFeed(t)
	unknown := do(t, base, request{method: http.MethodPost, path: f.path(), header: map[string]string{
		"Swarm-Postage-Batch-Id": "cc" + strings.Repeat("00", 31),
	}})
	if unknown.status != http.StatusNotFound || strings.TrimSpace(unknown.body) != `{"code":404,"message":"batch with id not found"}` {
		t.Errorf("unknown batch: status %d, body %q; want 404 batch with id not found", unknown.status, unknown.body)
	}
	big := do(t, base, request{method: http.MethodPost, path: f.path(), header: map[string]string{
		"Swarm-Postage-Batch-Id": "cc" + strings.Repeat("00", 31),
	}, body: strings.Repeat("x", swarm.ChunkWithSpanSize+1)})
	if big.status != http.StatusRequestEntityTooLarge {
		t.Errorf("body over the limit: status %d, body %q; want 413", big.status, big.body)
	}
}
