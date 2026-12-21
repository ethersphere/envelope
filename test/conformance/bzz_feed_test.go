// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/feeds"
	"github.com/ethersphere/envelope/pkg/feeds/sequence"
)

// TestBzzFeed checks GET /bzz through a feed manifest: bee follows the
// feed's latest update (a v2 update wraps the root chunk of a website's
// manifest) and serves the site, with the feed index and version headers and
// no ETag. A feed without updates is a 404.
func TestBzzFeed(t *testing.T) {
	t.Parallel()
	base := target(t)
	site := uploadSite(t, base.String())

	// The site manifest's root chunk, which the update wraps.
	root := do(t, base, request{path: "/chunks/" + site})
	if root.status != http.StatusOK {
		t.Fatalf("GET /chunks/<site>: status %d", root.status)
	}
	wrapped, err := cac.New([]byte(root.body[swarm.SpanSize:]))
	if err != nil {
		t.Fatal(err)
	}
	if wrapped.Address().String() != site {
		t.Fatalf("site manifest root is not a single plain chunk (%s, want %s)", wrapped.Address(), site)
	}

	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.NewDefaultSigner(key)
	ownerAddr, err := signer.EthereumAddress()
	if err != nil {
		t.Fatal(err)
	}
	owner := hex.EncodeToString(ownerAddr.Bytes())
	newTopic := func() string {
		topic := make([]byte, swarm.HashSize)
		if _, err := rand.Read(topic); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(topic)
	}
	topic := newTopic()

	// Update 0 of the sequence feed: a SOC with the feed's id for index 0.
	topicBytes, _ := hex.DecodeString(topic)
	id, err := feeds.Id(topicBytes, sequence.NewIndex(0))
	if err != nil {
		t.Fatal(err)
	}
	update, err := soc.New(id, wrapped).Sign(signer)
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(update)
	if err != nil {
		t.Fatal(err)
	}
	upload(t, base.String(), "/soc/"+owner+"/"+hex.EncodeToString(id)+"?sig="+hex.EncodeToString(s.Signature()), nil, string(wrapped.Data()))

	feed, _ := upload(t, base.String(), "/feeds/"+owner+"/"+topic, nil, "")
	resp := do(t, base, request{path: "/bzz/" + feed + "/"})
	if resp.status != http.StatusOK || resp.body != "<h1>index</h1>\n" {
		t.Fatalf("GET /bzz/<feed>/: status %d, body %q; want 200 and the site's index", resp.status, resp.body)
	}
	wantHeader(t, resp, "Swarm-Feed-Index", "0000000000000000")
	wantHeader(t, resp, "Swarm-Feed-Resolved-Version", "v2")
	wantHeader(t, resp, "ETag", "")
	wantHeader(t, resp, "Content-Type", "text/html; charset=utf-8")

	page := do(t, base, request{path: "/bzz/" + feed + "/sub/page.txt"})
	if page.status != http.StatusOK || page.body != "sub page\n" {
		t.Fatalf("GET /bzz/<feed>/sub/page.txt: status %d, body %q", page.status, page.body)
	}

	empty, _ := upload(t, base.String(), "/feeds/"+owner+"/"+newTopic(), nil, "")
	if resp := do(t, base, request{path: "/bzz/" + empty + "/"}); resp.status != http.StatusNotFound {
		t.Fatalf("GET /bzz/<feed without updates>/: status %d, body %q; want 404", resp.status, resp.body)
	}
}
