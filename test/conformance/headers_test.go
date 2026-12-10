// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"net/http"
	"testing"
)

// TestNoSniff checks that responses carry X-Content-Type-Options: nosniff, as
// bee's full-API handler chain sets it on every route (pkg/api/router.go,
// EnableFullAPI). Error responses count: the header is set before the route
// runs.
func TestNoSniff(t *testing.T) {
	t.Parallel()
	base := target(t)

	paths := []string{
		"/health",
		"/node",
		"/chunks/" + missingAddr,
		"/bytes/" + missingAddr,
		"/bzz/" + missingAddr + "/",
	}
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodGet, path: p})
			wantHeader(t, resp, "X-Content-Type-Options", "nosniff")
		})
	}
}
