// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// readHeaderTimeout is bee's API server ReadHeaderTimeout (pkg/node/node.go).
const readHeaderTimeout = 3 * time.Second

// TestContentLengthWithoutGzip checks that a client that does not accept gzip
// gets the body with its Content-Length, as bee sends small JSON responses.
func TestContentLengthWithoutGzip(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, p := range []string{"/health", "/node"} {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodGet, path: p})
			wantHeader(t, resp, "Content-Encoding", "")
			if resp.contentLength != int64(len(resp.body)) {
				t.Errorf("Content-Length = %d, want %d (status %d)", resp.contentLength, len(resp.body), resp.status)
			}
		})
	}
}

// TestSlowHeadersClosed checks that a client that never finishes its request
// headers is disconnected after about bee's read-header timeout, rather than
// holding the connection open.
func TestSlowHeadersClosed(t *testing.T) {
	t.Parallel()
	base := target(t)

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", base.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: "+base.Host+"\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}

	start := time.Now()
	_ = conn.SetReadDeadline(start.Add(readHeaderTimeout + 10*time.Second))
	_, _ = io.Copy(io.Discard, conn) // returns when the server closes the connection
	if elapsed := time.Since(start); elapsed > readHeaderTimeout+3*time.Second {
		t.Fatalf("connection still open after %v, want closed after about %v", elapsed, readHeaderTimeout)
	}
}
