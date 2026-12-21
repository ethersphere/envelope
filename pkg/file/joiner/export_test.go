// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package joiner

// SubtrieSection exposes subtrieSection for tests.
func SubtrieSection(maxBranching, refLength, startIdx, payloadSize, parities int, subtrieSize int64) (int64, error) {
	j := &joiner{maxBranching: maxBranching, refLength: refLength}
	return j.subtrieSection(startIdx, payloadSize, parities, subtrieSize)
}
