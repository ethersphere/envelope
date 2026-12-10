// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package conformance holds a test suite that is pointed at a running HTTP
// server and checks that it behaves like bee's API: status codes, headers and
// bodies, including the browser-facing details (CORS, Origin and Host checks,
// nosniff). It must pass against bee itself and against the envelope.
//
// The tests are behind the "conformance" build tag and read the target from
// BEE_API_URL; without it they skip. Run them with:
//
//	BEE_API_URL=http://127.0.0.1:1733 make test-conformance
package conformance
