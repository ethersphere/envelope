// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package stamping opens the node's stamping state for the envelope: the
// stamper store (each batch's stamp issuer with its bucket counters, and the
// stamp issued for each chunk) and the stamp issuers on top of it.
//
// The envelope owns this state: bee opens it through Open, passed in with
// cmd.WithOpenStamping. Open still uses bee's own node.OpenStamping; owning
// the opener is what lets the envelope change how the state is opened later.
// Bee uses the same state for the upload routes the envelope proxies to it,
// so there is one instance per node whoever stamps, and bee closes it on
// shutdown once nothing uses it any more.
//
// The store stays where bee keeps it, <data-dir>/stamperstore, in bee's
// format, so the data dir still works with plain bee in both directions.
package stamping

import (
	"fmt"
	"path/filepath"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
)

// DirName is the stamper store's directory in the data dir: bee's.
const DirName = "stamperstore"

// Open opens the node's stamping state from p.DataDir (in memory when it is
// empty) with bee's own node.OpenStamping, so the store and its directory
// are bee's in every detail, and logs what it opened. After an unclean
// shutdown the stamp issuers recover their bucket counts from the stamps in
// the store, as bee's do.
func Open(p node.StampingParams) (storage.Store, postage.Service, error) {
	stamps, issuers, err := node.OpenStamping(p)
	if err != nil {
		return nil, nil, fmt.Errorf("open stamping state: %w", err)
	}
	path := ""
	if p.DataDir != "" {
		path = filepath.Join(p.DataDir, DirName)
	}
	p.Logger.WithName("envelope").Build().Info("envelope opened the stamping state", "path", path, "issuers", len(issuers.StampIssuers()))
	return stamps, issuers, nil
}
