// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package stamping opens the node's stamping state for the envelope: the
// stamper store (each batch's stamp issuer with its bucket counters, and the
// stamp issued for each chunk) and the stamp issuers on top of it.
//
// The envelope owns this state: bee opens it through Open, passed in with
// cmd.WithOpenStamping, instead of with its own node.OpenStamping. Bee still
// uses it for the upload routes the envelope proxies to it, so there is one
// instance per node whoever stamps, and bee closes it on shutdown once
// nothing uses it any more.
//
// The store stays where bee keeps it, <data-dir>/stamperstore, in bee's
// format, so the data dir still works with plain bee in both directions.
package stamping

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storage/leveldbstore"
)

// DirName is the stamper store's directory in the data dir: bee's.
const DirName = "stamperstore"

// Open opens the node's stamping state from p.DataDir (in memory when it is
// empty). After an unclean shutdown the stamp issuers recover their bucket
// counts from the stamps in the store, as bee's do.
func Open(p node.StampingParams) (storage.Store, postage.Service, error) {
	logger := p.Logger.WithName("envelope").Build()
	path := ""
	if p.DataDir != "" {
		path = filepath.Join(p.DataDir, DirName)
		// leveldb would create the directory world-readable; the issuers'
		// data is the node's, so keep it private as bee does.
		if err := os.MkdirAll(path, 0o700); err != nil {
			return nil, nil, fmt.Errorf("stamper store directory: %w", err)
		}
	}
	stamps, dirty, err := leveldbstore.New(path, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("stamper store: %w", err)
	}
	issuers, err := postage.NewService(p.Logger, stamps, p.Batches, p.ChainID, dirty)
	if err != nil {
		_ = stamps.Close()
		return nil, nil, fmt.Errorf("stamp issuers: %w", err)
	}
	logger.Info("envelope opened the stamping state", "path", path, "issuers", len(issuers.StampIssuers()), "unclean_shutdown", dirty)
	return stamps, issuers, nil
}
