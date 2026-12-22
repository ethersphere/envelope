// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/resolver"
	"github.com/ethersphere/envelope/pkg/resolver/cidv1"
	"github.com/ethersphere/envelope/pkg/resolver/multiresolver"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/spf13/viper"
)

// fakeResolver resolves the names it holds and fails every other one, as an
// ENS resolver that doesn't know a name. It counts the lookups.
type fakeResolver struct {
	mu    sync.Mutex
	names map[string]swarm.Address
	calls int
}

func (f *fakeResolver) Resolve(name string) (swarm.Address, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if addr, ok := f.names[name]; ok {
		return addr, nil
	}
	return swarm.ZeroAddress, fmt.Errorf("%s: %w", name, resolver.ErrNotFound)
}

func (f *fakeResolver) lookups() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// testCID is the CID bee's CID resolver reads ref from, with codec.
func testCID(t *testing.T, ref swarm.Address, codec uint64) string {
	t.Helper()
	mh, err := multihash.Encode(ref.Bytes(), multihash.KECCAK_256)
	if err != nil {
		t.Fatalf("multihash: %v", err)
	}
	return cid.NewCidV1(codec, mh).String()
}

// namesEnv serves the envelope router over store, resolving names with res,
// with a bee that fails the test if anything reaches it.
func namesEnv(t *testing.T, store *chunkStore, res nameResolver) string {
	t.Helper()
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("bee api called: %s %s", r.Method, r.URL.Path)
	}))
	t.Cleanup(bee.Close)
	beeURL, _ := url.Parse(bee.URL)
	srv := httptest.NewServer((&Api{beeURL: beeURL, chunks: store, resolver: res}).newRouter())
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestBytesGetNames checks that GET and HEAD /bytes/{address} with an ENS
// name or a CID are served in-process at the reference the name resolves
// to, as bee serves them: the data, and the resolved reference as ETag.
// CIDs go through bee's own resolver, as the envelope builds it.
func TestBytesGetNames(t *testing.T) {
	store := newChunkStore()
	data := testData(3 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	encrypted := testData(swarm.ChunkSize + 7)
	encRef := store.split(t, encrypted, true, redundancy.NONE)

	beeResolver, err := newResolver(viper.New(), log.Noop)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	ens := &fakeResolver{names: map[string]swarm.Address{"swarm.eth": ref, "secret.eth": encRef}}

	tests := []struct {
		name, method, path string
		res                nameResolver
		ref                swarm.Address
		want               []byte
	}{
		{"ens name", http.MethodGet, "/bytes/swarm.eth", ens, ref, data},
		{"ens name, head", http.MethodHead, "/bytes/swarm.eth", ens, ref, nil},
		{"ens name of an encrypted reference", http.MethodGet, "/bytes/secret.eth", ens, encRef, encrypted},
		{"ens name under v1", http.MethodGet, "/v1/bytes/swarm.eth", ens, ref, data},
		{"manifest cid", http.MethodGet, "/bytes/" + testCID(t, ref, cidv1.SwarmManifestCodec), beeResolver, ref, data},
		{"feed cid", http.MethodGet, "/bytes/" + testCID(t, ref, cidv1.SwarmFeedCodec), beeResolver, ref, data},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := namesEnv(t, store, tc.res)
			resp, body := bytesRequest(t, tc.method, env+tc.path, nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d %s, want 200", resp.StatusCode, body)
			}
			if !bytes.Equal(body, tc.want) {
				t.Fatalf("got %d bytes, want the %d bytes split", len(body), len(tc.want))
			}
			if got, want := resp.Header.Get("ETag"), fmt.Sprintf("%q", tc.ref); got != want {
				t.Errorf("ETag %s, want %s", got, want)
			}
		})
	}
}

// TestBzzGetNames checks that GET /bzz/{address}/{path} with an ENS name or
// a CID reads the manifest the name resolves to.
func TestBzzGetNames(t *testing.T) {
	store := newChunkStore()
	files, rootMeta := testSite()
	ref := store.storeManifest(t, files, rootMeta)
	beeResolver, err := newResolver(viper.New(), log.Noop)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	ens := &fakeResolver{names: map[string]swarm.Address{"site.eth": ref}}

	tests := []struct {
		name, path string
		res        nameResolver
		want       string
	}{
		{"ens name, index document", "/bzz/site.eth/", ens, "<h1>home</h1>"},
		{"ens name, file", "/bzz/site.eth/dir/b.txt", ens, "inside dir"},
		{"cid", "/bzz/" + testCID(t, ref, cidv1.SwarmManifestCodec) + "/a.txt", beeResolver, "abcdefghijklmnopqrstuvwxyz"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := namesEnv(t, store, tc.res)
			resp, body := bytesRequest(t, http.MethodGet, env+tc.path, nil)
			if resp.StatusCode != http.StatusOK || string(body) != tc.want {
				t.Fatalf("got %d %q, want 200 %q", resp.StatusCode, body, tc.want)
			}
		})
	}
}

// TestChunkGetNames checks that GET /chunks/{address} with an ENS name or a
// CID is served in-process at the chunk the name resolves to, as bee serves
// it. CIDs go through bee's own resolver, as the envelope builds it.
func TestChunkGetNames(t *testing.T) {
	store := newChunkStore()
	data := testData(swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	beeResolver, err := newResolver(viper.New(), log.Noop)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	ens := &fakeResolver{names: map[string]swarm.Address{"chunk.eth": ref}}

	envHex := namesEnv(t, store, ens)
	_, want := bytesRequest(t, http.MethodGet, envHex+"/chunks/"+ref.String(), nil)

	tests := []struct {
		name, path string
		res        nameResolver
	}{
		{"ens name", "/chunks/chunk.eth", ens},
		{"ens name under v1", "/v1/chunks/chunk.eth", ens},
		{"manifest cid", "/chunks/" + testCID(t, ref, cidv1.SwarmManifestCodec), beeResolver},
		{"feed cid", "/chunks/" + testCID(t, ref, cidv1.SwarmFeedCodec), beeResolver},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := namesEnv(t, store, tc.res)
			resp, body := bytesRequest(t, http.MethodGet, env+tc.path, nil)
			if resp.StatusCode != http.StatusOK || !bytes.Equal(body, want) {
				t.Fatalf("got %d %d bytes, want 200 and the chunk", resp.StatusCode, len(body))
			}
		})
	}
}

// TestNamesProxied checks that downloads by name the envelope can't resolve
// go to bee unchanged, for bee to answer with its own error: a name the
// resolver doesn't know, a CID of a codec bee refuses, and any name when
// there is no resolver. A request bee would refuse for its headers goes to
// bee without a lookup.
func TestNamesProxied(t *testing.T) {
	ref := swarm.MustParseHexAddress("aa00000000000000000000000000000000000000000000000000000000000000")
	beeResolver, err := newResolver(viper.New(), log.Noop)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	tests := []struct {
		name, path  string
		header      map[string]string
		res         nameResolver
		wantLookups int // -1 to not check
	}{
		{name: "unknown ens name", path: "/bytes/nobody.eth", res: &fakeResolver{}, wantLookups: 1},
		{name: "unknown ens name on bzz", path: "/bzz/nobody.eth/", res: &fakeResolver{}, wantLookups: 1},
		{name: "unknown ens name on chunks", path: "/chunks/nobody.eth", res: &fakeResolver{}, wantLookups: 1},
		{name: "unknown ens name on grantee", path: "/grantee/nobody.eth", res: &fakeResolver{}, wantLookups: 1},
		{name: "ens name without an endpoint", path: "/bytes/swarm.eth", res: beeResolver, wantLookups: -1},
		{name: "cid of another codec", path: "/bytes/" + testCID(t, ref, 0x70), res: beeResolver, wantLookups: -1},
		{name: "no resolver", path: "/bytes/swarm.eth", wantLookups: -1},
		{name: "no resolver on chunks", path: "/chunks/swarm.eth", wantLookups: -1},
		{name: "bad header, no lookup", path: "/bytes/swarm.eth", header: map[string]string{"Swarm-Redundancy-Level": "9"}, res: &fakeResolver{names: map[string]swarm.Address{"swarm.eth": ref}}},
		{name: "cache off, no lookup", path: "/bzz/swarm.eth/", header: map[string]string{"Swarm-Cache": "false"}, res: &fakeResolver{names: map[string]swarm.Address{"swarm.eth": ref}}},
		{name: "cache header on chunks, no lookup", path: "/chunks/swarm.eth", header: map[string]string{"Swarm-Cache": "true"}, res: &fakeResolver{names: map[string]swarm.Address{"swarm.eth": ref}}},
		{name: "cache off on grantee, no lookup", path: "/grantee/swarm.eth", header: map[string]string{"Swarm-Cache": "false"}, res: &fakeResolver{names: map[string]swarm.Address{"swarm.eth": ref}}},
		{name: "chunk name of a short address", path: "/chunks/short.eth", res: &fakeResolver{names: map[string]swarm.Address{"short.eth": swarm.NewAddress(ref.Bytes()[:16])}}, wantLookups: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Method + " " + r.URL.Path
				w.Header().Set("X-From-Bee", "yes")
			}))
			defer bee.Close()
			beeURL, _ := url.Parse(bee.URL)
			store := newChunkStore()
			access, _ := newAccess(t)
			srv := httptest.NewServer((&Api{beeURL: beeURL, chunks: store, resolver: tc.res, access: access}).newRouter())
			defer srv.Close()

			resp, _ := bytesRequest(t, http.MethodGet, srv.URL+tc.path, tc.header)
			if resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("answered by the envelope (status %d), want bee", resp.StatusCode)
			}
			if want := http.MethodGet + " " + tc.path; got != want {
				t.Errorf("bee got %q, want %q", got, want)
			}
			if store.gets != 0 {
				t.Errorf("envelope retrieved %d chunks", store.gets)
			}
			if f, ok := tc.res.(*fakeResolver); ok && tc.wantLookups >= 0 && f.lookups() != tc.wantLookups {
				t.Errorf("%d lookups, want %d", f.lookups(), tc.wantLookups)
			}
		})
	}
}

// TestNewResolver checks the resolver the envelope builds from bee's
// resolver-options: CIDs resolve without an endpoint, an ENS name without
// one fails as in bee, and endpoints bee refuses fail the start.
func TestNewResolver(t *testing.T) {
	ref := swarm.MustParseHexAddress("aa00000000000000000000000000000000000000000000000000000000000000")
	r, err := newResolver(viper.New(), log.Noop)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	defer r.Close()
	got, err := r.Resolve(testCID(t, ref, cidv1.SwarmManifestCodec))
	if err != nil || !got.Equal(ref) {
		t.Fatalf("cid resolved to %s, %v; want %s", got, err, ref)
	}
	if _, err := r.Resolve("swarm.eth"); !errors.Is(err, resolver.ErrServiceNotAvailable) {
		t.Fatalf("ens name without an endpoint: %v, want %v", err, resolver.ErrServiceNotAvailable)
	}

	cfg := viper.New()
	cfg.Set(optionResolverEndpoints, []string{strings.Repeat("a", 64) + ":http://127.0.0.1:1"})
	if _, err := newResolver(cfg, log.Noop); !errors.Is(err, multiresolver.ErrTLDTooLong) {
		t.Fatalf("a TLD over 63 letters: %v, want %v", err, multiresolver.ErrTLDTooLong)
	}
}
