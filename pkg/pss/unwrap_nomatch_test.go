// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package pss_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/envelope/pkg/pss"
)

// TestUnwrapNoTopicMatch guards against Unwrap reporting success with the last
// tried topic when none of them decrypts the chunk.
func TestUnwrapNoTopicMatch(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := pss.Wrap(context.Background(), pss.NewTopic("sent"), []byte("payload"), &key.PublicKey, newTargets(4, 1))
	if err != nil {
		t.Fatal(err)
	}

	topic, msg, err := pss.Unwrap(context.Background(), key, chunk, []pss.Topic{pss.NewTopic("other-1"), pss.NewTopic("other-2")})
	if !errors.Is(err, pss.ErrNoTopicMatch) {
		t.Fatalf("got error %v, want %v", err, pss.ErrNoTopicMatch)
	}
	if msg != nil || topic != (pss.Topic{}) {
		t.Fatalf("got topic %x and message %x, want none", topic, msg)
	}
}
