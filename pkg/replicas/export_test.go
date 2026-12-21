// Copyright 2023 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package replicas

import "github.com/ethersphere/bee/v2/pkg/storage"

var Signer = signer

func Wait(g storage.Getter) {
	g.(*getter).wg.Wait()
}
