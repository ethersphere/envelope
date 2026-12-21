// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package joiner_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/storage/inmemchunkstore"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/joiner"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// TestMalformedIntermediateChunk guards against intermediate chunks whose
// payload is not a whole number of references followed by the parities. A
// misaligned payload made ChunkAddresses slice past the end of the data and
// panic, and a payload with fewer references than parities was read as an
// empty file without an error.
func TestMalformedIntermediateChunk(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		level   redundancy.Level
		payload func(leaf swarm.Address) []byte
	}{
		{
			name:  "misaligned references",
			level: redundancy.NONE,
			payload: func(leaf swarm.Address) []byte {
				return append(append([]byte(nil), leaf.Bytes()...), 0x01)
			},
		},
		{
			name:  "fewer references than parities",
			level: redundancy.MEDIUM,
			payload: func(leaf swarm.Address) []byte {
				return append([]byte(nil), leaf.Bytes()...)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			store := inmemchunkstore.New()

			leaf, err := cac.New(make([]byte, swarm.ChunkSize))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, leaf); err != nil {
				t.Fatal(err)
			}

			span := make([]byte, swarm.SpanSize)
			binary.LittleEndian.PutUint64(span, 2*swarm.ChunkSize)
			if tc.level != redundancy.NONE {
				redundancy.EncodeLevel(span, tc.level)
			}
			root, err := cac.NewWithDataSpan(append(span, tc.payload(leaf.Address())...))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, root); err != nil {
				t.Fatal(err)
			}

			j, size, err := joiner.New(ctx, store, store, root.Address(), tc.level)
			if err != nil {
				t.Fatal(err)
			}

			read := make(chan error, 1)
			go func() {
				_, err := j.ReadAt(make([]byte, size), 0)
				read <- err
			}()
			select {
			case err := <-read:
				if !errors.Is(err, joiner.ErrMalformedTrie) {
					t.Fatalf("ReadAt: got error %v, want %v", err, joiner.ErrMalformedTrie)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("ReadAt did not return")
			}

			err = j.IterateChunkAddresses(func(swarm.Address) error { return nil })
			if !errors.Is(err, joiner.ErrMalformedTrie) {
				t.Fatalf("IterateChunkAddresses: got error %v, want %v", err, joiner.ErrMalformedTrie)
			}
		})
	}
}
