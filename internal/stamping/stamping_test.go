// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package stamping_test

import (
	"bytes"
	"crypto/rand"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	batchstoremock "github.com/ethersphere/bee/v2/pkg/postage/batchstore/mock"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storage/leveldbstore"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/stamping"
)

var testBatchID = bytes.Repeat([]byte{7}, 32)

func params(dataDir string) node.StampingParams {
	// Block 100: the test batch (created at block 0) is usable.
	batches := batchstoremock.New(batchstoremock.WithChainState(&postage.ChainState{Block: 100, TotalAmount: big.NewInt(0), CurrentPrice: big.NewInt(0)}))
	return node.StampingParams{Logger: log.Noop, DataDir: dataDir, Batches: batches, ChainID: 1}
}

// open opens the stamping state with fn and closes it, issuers first as bee
// does, when the test ends unless the test closes it itself.
func open(t *testing.T, fn node.OpenStampingFunc, dataDir string) (storage.Store, postage.Service) {
	t.Helper()
	stamps, issuers, err := fn(params(dataDir))
	if err != nil {
		t.Fatalf("open stamping state: %v", err)
	}
	return stamps, issuers
}

func closeAll(t *testing.T, stamps storage.Store, issuers postage.Service) {
	t.Helper()
	if err := issuers.Close(); err != nil {
		t.Fatalf("close issuers: %v", err)
	}
	if err := stamps.Close(); err != nil {
		t.Fatalf("close stamper store: %v", err)
	}
}

func addIssuer(t *testing.T, issuers postage.Service) {
	t.Helper()
	if err := issuers.Add(postage.NewStampIssuer("kept", "", testBatchID, big.NewInt(1000), 20, 16, 0, true)); err != nil {
		t.Fatal(err)
	}
}

func checkIssuer(t *testing.T, issuers postage.Service) *postage.StampIssuer {
	t.Helper()
	got := issuers.StampIssuers()
	if len(got) != 1 || !bytes.Equal(got[0].ID(), testBatchID) || got[0].Label() != "kept" || got[0].Depth() != 20 {
		t.Fatalf("issuers: %+v", got)
	}
	return got[0]
}

func TestOpenPrivateDir(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("permission bits are not meaningful on windows")
	}
	dataDir := t.TempDir()
	stamps, issuers := open(t, stamping.Open, dataDir)
	closeAll(t, stamps, issuers)
	fi, err := os.Stat(filepath.Join(dataDir, stamping.DirName))
	if err != nil {
		t.Fatal(err)
	}
	if got := fi.Mode().Perm(); got != 0o700 {
		t.Fatalf("mode %O, want %O", got, 0o700)
	}
}

// TestOpenSameStateAsBee checks that the envelope and bee read each other's
// stamping state, so a data dir moves between the envelope and plain bee in
// both directions with its batches.
func TestOpenSameStateAsBee(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		write, read node.OpenStampingFunc
	}{
		{"envelope to bee", stamping.Open, node.OpenStamping},
		{"bee to envelope", node.OpenStamping, stamping.Open},
		{"envelope restart", stamping.Open, stamping.Open},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			stamps, issuers := open(t, tc.write, dataDir)
			addIssuer(t, issuers)
			closeAll(t, stamps, issuers)

			stamps, issuers = open(t, tc.read, dataDir)
			defer closeAll(t, stamps, issuers)
			checkIssuer(t, issuers)
		})
	}
}

// TestOpenRecoversAfterCrash checks that after an unclean shutdown the
// issuers get back the bucket counts of the stamps issued since they were
// last saved, so no stamp index is handed out twice.
func TestOpenRecoversAfterCrash(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	stamps, issuers := open(t, stamping.Open, dataDir)
	addIssuer(t, issuers)
	closeAll(t, stamps, issuers) // the issuer is saved with empty buckets

	stamps, issuers = open(t, stamping.Open, dataDir)
	issuer, save, err := issuers.GetStampIssuer(testBatchID)
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	stamper := postage.NewStamper(stamps, issuer, crypto.NewDefaultSigner(key))
	addr := make([]byte, swarm.HashSize)
	_, _ = rand.Read(addr)
	if _, err := stamper.Stamp(swarm.NewAddress(addr), swarm.NewAddress(addr)); err != nil {
		t.Fatal(err)
	}
	_ = save()

	// Crash: the store's database goes away without the clean close, and the
	// issuers never write their new counts.
	if err := stamps.(*leveldbstore.Store).DB().Close(); err != nil {
		t.Fatal(err)
	}
	_ = issuers.Close() // stops it; saving fails on the closed store

	stamps, issuers = open(t, stamping.Open, dataDir)
	defer closeAll(t, stamps, issuers)
	var used uint32
	for _, n := range checkIssuer(t, issuers).Buckets() {
		used += n
	}
	if used != 1 {
		t.Fatalf("bucket counts after the crash: %d stamps, want 1", used)
	}
}
