// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package twoprocess tests a bee node and an envelope that run as two
// processes: the order they start and stop in, and what the envelope does
// while bee is down. The tests are behind the conformance build tag and need
// both binaries; see ../conformance/README.md.
package twoprocess
