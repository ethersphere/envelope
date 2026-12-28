// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/spf13/viper"
)

// nodeGetChunks is a node whose Get fails as the node's chunk service does:
// with a *node.ChunkError that carries the code and the bee error.
type nodeGetChunks struct {
	*fakeChunks
	err error // the bee error every Get fails with
}

func (n nodeGetChunks) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	code := node.ChunkErrorInternal
	switch {
	case errors.Is(n.err, storage.ErrNotFound):
		code = node.ChunkErrorNotFound
	case errors.Is(n.err, topology.ErrNotFound):
		code = node.ChunkErrorUnavailable
	}
	return nil, &node.ChunkError{Address: addr, Code: code, Err: fmt.Errorf("retrieve: %w", n.err)}
}

// chunkNode is a node with every seam, whose chunks are chunks.
func chunkNode(t *testing.T, chunks node.Chunks) *node.Bee {
	t.Helper()
	return &node.Bee{
		Chunks:        chunks,
		Overlay:       swarm.RandAddress(t),
		Stabilized:    func() bool { return true },
		Stamping:      &node.Stamping{},
		Uploads:       newUploadStore(t),
		Pinning:       &testPins{},
		Cache:         discardPutter{},
		Stewardship:   &fakeStewardship{},
		AccessControl: &node.AccessControl{},
	}
}

// chunkTestConfig is the configuration of an envelope whose proxied routes
// reach no bee.
func chunkTestConfig() *viper.Viper {
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, "127.0.0.1:1")
	return cfg
}

// startChunkNode starts the envelope with node and returns the server and
// its URL.
func startChunkNode(t *testing.T, node *node.Bee) (*Server, string) {
	t.Helper()
	s := &Server{}
	addr, err := s.start(t.Context(), node, chunkTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	return s, "http://" + addr
}

// TestGetOverChunkRPCAnswersAsBee checks that a chunk read goes to the node
// over the chunk RPC, and that a failed read gets the answer bee gives: 404
// when no peer had the chunk, 503 when no peer was usable.
func TestGetOverChunkRPCAnswersAsBee(t *testing.T) {
	ch, err := cac.New([]byte("read over the chunk rpc"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		chunks     node.Chunks
		wantStatus int
		wantResult string
	}{
		{"found", &fakeChunks{chunks: map[string][]byte{ch.Address().String(): ch.Data()}}, http.StatusOK, "ok"},
		{"not found", nodeGetChunks{&fakeChunks{}, storage.ErrNotFound}, http.StatusNotFound, "not_found"},
		{"no usable peer", nodeGetChunks{&fakeChunks{}, topology.ErrNotFound}, http.StatusServiceUnavailable, "unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, base := startChunkNode(t, chunkNode(t, tc.chunks))

			resp, err := httpGet(t, base+"/chunks/"+ch.Address().String())
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status %d (%s), want %d", resp.StatusCode, body, tc.wantStatus)
			}
			if tc.wantStatus == http.StatusOK && string(body) != string(ch.Data()) {
				t.Fatalf("body %q, want the chunk's data", body)
			}
			want := map[string]uint64{"op=get result=" + tc.wantResult + " transport=grpc": 1}
			if got := histogramCounts(t, s.metrics.nodeCallDuration); !maps.Equal(got, want) {
				t.Fatalf("counted calls = %v, want %v", got, want)
			}
		})
	}
}

// TestStopRemovesChunkSocket checks that stopping the envelope stops the
// node's chunk RPC and leaves no socket directory behind.
func TestStopRemovesChunkSocket(t *testing.T) {
	s, _ := startChunkNode(t, chunkNode(t, &fakeChunks{}))
	dir := s.chunkDir
	if _, err := os.Stat(filepath.Join(dir, chunkSocketName)); err != nil {
		t.Fatalf("no socket while serving: %v", err)
	}

	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the socket directory %s is still there after Stop: %v", dir, err)
	}
}

// TestStopBeforeNodeLeavesNoChunkSocket checks that a node that comes up
// after the envelope has stopped gets no chunk RPC: nothing would close it.
func TestStopBeforeNodeLeavesNoChunkSocket(t *testing.T) {
	cfg := chunkTestConfig()
	s := &Server{}
	if err := s.PreStart(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}

	if _, err := s.start(t.Context(), chunkNode(t, &fakeChunks{}), cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.closeChunks)
	if s.chunkDir != "" {
		t.Fatalf("the node serves its chunks on %s after the envelope stopped", s.chunkDir)
	}
}
