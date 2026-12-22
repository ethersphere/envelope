// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// benchTransports are the ways to reach the node that BenchmarkTransport
// compares. connect returns the client side of a transport whose other side
// serves n, and registers its cleanup with b. To compare another transport,
// add it here.
var benchTransports = []struct {
	name    string
	connect func(b *testing.B, n node.Chunks) node.Chunks
}{
	{"in_process", func(_ *testing.B, n node.Chunks) node.Chunks { return n }},
}

const (
	benchChunks   = 1024
	benchFileSize = 10 << 20
	// benchParallelism times GOMAXPROCS callers run at once in the parallel
	// benchmarks.
	benchParallelism = 16
)

// BenchmarkTransport measures what the way to the node costs: single chunk
// calls, one at a time and many at once, and a file through the envelope's
// HTTP API. The node keeps its chunks in memory and does nothing else, so
// neither disk nor network hides the cost (docs/benchmarks.md).
func BenchmarkTransport(b *testing.B) {
	n := &benchNode{chunks: map[string]swarm.Chunk{}}
	chunks := make([]swarm.Chunk, benchChunks)
	for i := range chunks {
		data := make([]byte, swarm.ChunkSize)
		binary.LittleEndian.PutUint64(data, uint64(i))
		ch, err := cac.New(data)
		if err != nil {
			b.Fatal(err)
		}
		chunks[i] = ch
		n.chunks[ch.Address().ByteString()] = ch
	}
	file := testData(benchFileSize)
	store := storage.PutterFunc(func(_ context.Context, ch swarm.Chunk) error {
		n.chunks[ch.Address().ByteString()] = ch
		return nil
	})
	ref, err := builder.FeedPipeline(b.Context(), builder.NewPipelineBuilder(b.Context(), store, false, redundancy.NONE), bytes.NewReader(file))
	if err != nil {
		b.Fatal(err)
	}
	stamp := make([]byte, postage.StampSize)

	for _, tr := range benchTransports {
		b.Run(tr.name, func(b *testing.B) {
			client := tr.connect(b, n)
			get := func(i int) error {
				want := chunks[i%benchChunks]
				ch, err := client.Get(b.Context(), want.Address())
				if err == nil && len(ch.Data()) != len(want.Data()) {
					err = fmt.Errorf("got %d bytes, want %d", len(ch.Data()), len(want.Data()))
				}
				return err
			}
			put := func(i int) error {
				ch := chunks[i%benchChunks]
				_, err := client.Put(b.Context(), ch.Address(), ch.Data(), stamp)
				return err
			}
			b.Run("get/one", func(b *testing.B) { benchOne(b, get) })
			b.Run("get/parallel", func(b *testing.B) { benchParallel(b, get) })
			b.Run("put/one", func(b *testing.B) { benchOne(b, put) })
			b.Run("put/parallel", func(b *testing.B) { benchParallel(b, put) })
			b.Run("file/download", func(b *testing.B) { benchDownload(b, client, ref, file) })
			b.Run("file/upload", func(b *testing.B) { benchUpload(b, client, file) })
		})
	}
}

// benchOne makes one call at a time.
func benchOne(b *testing.B, call func(i int) error) {
	b.Helper()
	b.SetBytes(swarm.ChunkSize)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if err := call(i); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

// benchParallel makes benchParallelism*GOMAXPROCS calls at once.
func benchParallel(b *testing.B, call func(i int) error) {
	b.Helper()
	b.SetBytes(swarm.ChunkSize)
	b.ReportAllocs()
	b.SetParallelism(benchParallelism)
	var callers atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		// Each caller counts for itself, from a chunk of its own: a shared
		// counter would cost more than an in-process call.
		for i := int(callers.Add(1)) * 7; pb.Next(); i++ {
			if err := call(i); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// benchDownload reads the file at ref with GET /bytes.
func benchDownload(b *testing.B, chunks node.Chunks, ref swarm.Address, file []byte) {
	b.Helper()
	srv := newBenchEnv(b, &Api{chunks: chunks})
	b.SetBytes(int64(len(file)))
	b.ReportAllocs()
	for b.Loop() {
		req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, srv.URL+"/bytes/"+ref.String(), nil)
		if err != nil {
			b.Fatal(err)
		}
		if n := benchDo(b, srv.Client(), req, http.StatusOK); n != int64(len(file)) {
			b.Fatalf("got %d bytes, want %d", n, len(file))
		}
	}
}

// benchUpload writes the file with a direct POST /bytes. It is uploaded once
// before the clock starts: every upload measured finds its stamps issued.
func benchUpload(b *testing.B, chunks node.Chunks, file []byte) {
	b.Helper()
	st := newStampingEnv(b, usableBatch())
	srv := newBenchEnv(b, &Api{chunks: chunks, stamping: st.stamping})
	upload := func() {
		b.Helper()
		req, err := http.NewRequestWithContext(b.Context(), http.MethodPost, srv.URL+"/bytes", bytes.NewReader(file))
		if err != nil {
			b.Fatal(err)
		}
		for k, v := range directUpload(st.batch.id, "Swarm-Redundancy-Level", "0") {
			req.Header.Set(k, v)
		}
		benchDo(b, srv.Client(), req, http.StatusCreated)
	}
	upload()
	b.SetBytes(int64(len(file)))
	b.ReportAllocs()
	for b.Loop() {
		upload()
	}
}

// benchDo sends req, checks the status and returns the size of the body.
func benchDo(b *testing.B, client *http.Client, req *http.Request, wantStatus int) int64 {
	b.Helper()
	resp, err := client.Do(req)
	if err != nil {
		b.Fatal(err)
	}
	defer resp.Body.Close()
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil || resp.StatusCode != wantStatus {
		b.Fatalf("got %d (%v), want %d", resp.StatusCode, err, wantStatus)
	}
	return n
}

// newBenchEnv serves api with a bee that fails the benchmark if anything
// reaches it.
func newBenchEnv(b *testing.B, api *Api) *httptest.Server {
	b.Helper()
	bee := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		b.Errorf("bee api called: %s %s", r.Method, r.URL.Path)
	}))
	b.Cleanup(bee.Close)
	beeURL, err := url.Parse(bee.URL)
	if err != nil {
		b.Fatal(err)
	}
	api.beeURL = beeURL
	srv := httptest.NewServer(api.newRouter())
	b.Cleanup(srv.Close)
	return srv
}

// benchNode is a node that has its chunks in memory and takes every put. Its
// chunks don't change while it serves, so reads need no lock.
type benchNode struct {
	chunks map[string]swarm.Chunk
}

func (n *benchNode) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	ch, ok := n.chunks[addr.ByteString()]
	if !ok {
		return nil, &node.ChunkError{Address: addr, Code: node.ChunkErrorNotFound, Err: storage.ErrNotFound}
	}
	return ch, nil
}

func (n *benchNode) Put(_ context.Context, addr swarm.Address, _, _ []byte) (*node.UploadReceipt, error) {
	return &node.UploadReceipt{Address: addr}, nil
}
