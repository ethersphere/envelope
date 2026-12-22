// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

// FuzzInProcessFeedGet feeds GET /feeds/{owner}/{topic} requests to
// inProcessFeedGet, which reads the path, query and headers of every feed
// lookup before bee sees them. When it takes one, it must be a GET whose
// owner is a non-zero hex address, whose topic is non-empty hex, whose
// after and index parse as uint64 when present, whose Swarm-Only-Root-Chunk
// parses as a bool, and, unless only the root is asked for, whose download
// headers leave the cache on.
func FuzzInProcessFeedGet(f *testing.F) {
	feed := newUnitFeed(f)
	topic := hex.EncodeToString(feed.topic)

	// method, owner, topic, after, send after, index, send index, only-root, send only-root, cache, send cache
	f.Add("GET", feed.owner, topic, "", false, "", false, "", false, "", false)
	f.Add("GET", "0x"+feed.owner, topic, "1", true, "", false, "", false, "", false)
	f.Add("GET", feed.owner, topic, "", false, "0", true, "", false, "", false)
	f.Add("GET", feed.owner, topic, "abc", true, "", false, "", false, "", false)
	f.Add("GET", feed.owner, topic, "", false, "", false, "true", true, "", false)
	f.Add("GET", feed.owner, topic, "", false, "", false, "maybe", true, "", false)
	f.Add("GET", feed.owner, topic, "", false, "", false, "", false, "false", true)
	f.Add("HEAD", feed.owner, topic, "", false, "", false, "", false, "", false)
	f.Add("GET", "xyz", topic, "", false, "", false, "", false, "", false)
	f.Add("GET", feed.owner, "xyz", "", false, "", false, "", false, "", false)
	f.Add("GET", feed.owner[:len(feed.owner)-2], topic, "", false, "", false, "", false, "", false)

	api := &Api{chunks: &fakeChunks{}}
	f.Fuzz(func(t *testing.T, method, owner, topic, after string, sendAfter bool, index string, sendIndex bool, onlyRoot string, sendOnlyRoot bool, cache string, sendCache bool) {
		if !isValidHeaderValue(onlyRoot) || !isValidHeaderValue(cache) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/feeds/x/y", nil)
		r.Method = method
		r.SetPathValue("owner", owner)
		r.SetPathValue("topic", topic)
		q := r.URL.Query()
		if sendAfter {
			q.Set("after", after)
		}
		if sendIndex {
			q.Set("index", index)
		}
		r.URL.RawQuery = q.Encode()
		if sendOnlyRoot {
			r.Header.Set(SwarmOnlyRootChunk, onlyRoot)
		}
		if sendCache {
			r.Header.Set(SwarmCacheHeader, cache)
		}

		req, ok := api.inProcessFeedGet(r)
		if !ok {
			return
		}
		if method != http.MethodGet {
			t.Fatalf("took method %q", method)
		}
		if !common.IsHexAddress(owner) || common.HexToAddress(owner) == (common.Address{}) || req.owner != common.HexToAddress(owner) {
			t.Fatalf("took owner %q as %s", owner, req.owner.Hex())
		}
		wantTopic, err := hex.DecodeString(topic)
		if err != nil || len(wantTopic) == 0 || string(req.topic) != string(wantTopic) {
			t.Fatalf("took topic %q as %x", topic, req.topic)
		}
		if sendAfter {
			n, err := strconv.ParseUint(after, 10, 64)
			if err != nil || req.after != n {
				t.Fatalf("took after %q as %d", after, req.after)
			}
		} else if req.after != 0 {
			t.Fatalf("took after %d without the query", req.after)
		}
		if sendIndex {
			n, err := strconv.ParseUint(index, 10, 64)
			if err != nil || req.index == nil || *req.index != n {
				t.Fatalf("took index %q", index)
			}
		} else if req.index != nil {
			t.Fatal("took index without the query")
		}
		if sendOnlyRoot {
			v, err := strconv.ParseBool(onlyRoot)
			if err != nil || req.onlyRoot != v {
				t.Fatalf("took only-root %q as %t", onlyRoot, req.onlyRoot)
			}
		} else if req.onlyRoot {
			t.Fatal("took only-root without the header")
		}
		if !req.onlyRoot && sendCache {
			on, err := strconv.ParseBool(cache)
			if err != nil || !on {
				t.Fatalf("took cache %q on a joined download", cache)
			}
		}
	})
}
