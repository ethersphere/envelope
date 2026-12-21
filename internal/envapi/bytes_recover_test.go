// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// TestBytesRecoverTwice reads erasure-coded content with chunks missing from
// the network twice, as beekeeper's redundancy check does. The chunks a read
// recovers from parity go to the node's cache, as in bee, so later reads find
// them there. Without the cache they are recovered again, by a later decoder
// of the same read or by the second read, and the fetches that failed the
// first time fail at once (bee remembers them for a while), so the recovery
// gives up and the body ends short.
func TestBytesRecoverTwice(t *testing.T) {
	t.Parallel()

	data := testData(307200)
	for seed := int64(0); seed < 10; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()

			network := newChunkStore()
			ref := network.split(t, data, false, redundancy.STRONG)
			dropChunks(network, ref, 4, seed)
			ns := &netStore{network: network, cache: map[string][]byte{}, failed: map[string]bool{}}

			beeSrv := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(beeSrv.Close)
			beeURL, err := url.Parse(beeSrv.URL)
			if err != nil {
				t.Fatal(err)
			}
			api := &Api{beeURL: beeURL, chunks: ns, cache: ns.cachePutter(), logger: log.Noop}
			srv := httptest.NewServer(api.newRouter())
			t.Cleanup(srv.Close)

			for _, read := range []string{"first", "second"} {
				status, body, err := fallbackGet(t, srv.URL+"/bytes/"+ref.String())
				if err != nil || status != http.StatusOK || !bytes.Equal(body, data) {
					t.Fatalf("%s read: status %d, %d of %d bytes, error %v", read, status, len(body), len(data), err)
				}
			}
			if ns.cached() == 0 {
				t.Fatal("no recovered chunk was cached")
			}
		})
	}
}

// dropChunks deletes n chunks other than the root from the store, picked
// at random with seed, as beekeeper's redundancy check does.
func dropChunks(s *chunkStore, root swarm.Address, n int, seed int64) {
	var addrs []string
	for a := range s.chunks {
		if a != root.String() {
			addrs = append(addrs, a)
		}
	}
	sort.Strings(addrs)
	r := rand.New(rand.NewSource(seed))
	r.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	for _, a := range addrs[:n] {
		delete(s.chunks, a)
	}
}

// netStore reads as the node's netstore does: its cache first, then the
// network. As in bee's retrieval, a chunk whose fetch failed or was canceled
// fails at once afterwards, and a missing chunk takes a while to fail.
type netStore struct {
	network *chunkStore
	mu      sync.Mutex
	cache   map[string][]byte
	failed  map[string]bool
}

func (s *netStore) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	key := addr.String()
	s.mu.Lock()
	data, cached := s.cache[key]
	failed := s.failed[key]
	s.mu.Unlock()
	if cached {
		return swarm.NewChunk(addr, data), nil
	}
	if failed {
		return nil, storage.ErrNotFound
	}
	s.network.mu.Lock()
	_, ok := s.network.chunks[key]
	s.network.mu.Unlock()
	wait := 5 * time.Millisecond
	if !ok {
		wait = 20 * time.Millisecond
	}
	select {
	case <-time.After(wait):
	case <-ctx.Done():
		ok = false
	}
	if !ok {
		s.mu.Lock()
		s.failed[key] = true
		s.mu.Unlock()
		return nil, storage.ErrNotFound
	}
	return s.network.Get(ctx, addr)
}

func (s *netStore) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	return s.network.Put(ctx, addr, data, stamp)
}

// cachePutter puts chunks in the netstore's cache, as node.Bee.Cache does.
func (s *netStore) cachePutter() storage.Putter {
	return storage.PutterFunc(func(_ context.Context, ch swarm.Chunk) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cache[ch.Address().String()] = ch.Data()
		return nil
	})
}

func (s *netStore) cached() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cache)
}

// fallbackGet downloads u with redundancy fallback on, and returns a read
// error instead of failing the test, so a short body can be reported.
func fallbackGet(t *testing.T, u string) (int, []byte, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Swarm-Redundancy-Fallback-Mode", "true")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}
