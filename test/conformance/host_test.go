// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"net"
	"net/http"
	"strings"
	"testing"
)

// beeBanner is what bee's API root answers when no other route matches.
const beeBanner = "Ethereum Swarm Bee"

// TestSubdomainSiteRouted checks that a request for <cid>.swarm.localhost
// reaches bee's subdomain handler, which routes by the Host header
// (pkg/api/router.go, mountAPI). The name here is not a valid CID, so the
// handler answers 400 without touching the network; the root banner means the
// Host header was lost on the way.
func TestSubdomainSiteRouted(t *testing.T) {
	t.Parallel()
	base := target(t)
	port := base.Port()
	host := "bah5acgza.swarm.localhost"
	if port != "" {
		host = net.JoinHostPort(host, port)
	}

	resp := do(t, base, request{method: http.MethodGet, path: "/", host: host})
	if strings.Contains(resp.body, beeBanner) {
		t.Fatalf("Host %q got bee's root banner: the subdomain router did not see the Host header", host)
	}
	if resp.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d from the subdomain handler; body %q", resp.status, http.StatusBadRequest, resp.body)
	}
}

// TestSameOriginPostWithoutFetchMetadata checks that a POST whose Origin is
// the server's own host passes bee's cross-origin check when the client sends
// no Sec-Fetch-Site header (older browsers, non-browser clients). bee then
// compares Origin with Host (pkg/api/api.go, isForbiddenCrossOriginRequest).
// The upload itself fails later for lack of a stamp; only a 403 is wrong.
func TestSameOriginPostWithoutFetchMetadata(t *testing.T) {
	t.Parallel()
	base := target(t)

	resp := do(t, base, request{
		method: http.MethodPost,
		path:   "/bytes",
		header: map[string]string{"Origin": base.Scheme + "://" + base.Host},
		body:   "hello",
	})
	if resp.status == http.StatusForbidden {
		t.Fatalf("same-origin POST rejected: status 403, body %q", resp.body)
	}
}
