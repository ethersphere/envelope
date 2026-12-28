// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/spf13/viper"
)

// TestServeRoutesBySeam checks an envelope that runs as its own process,
// with only the node's chunk service: it serves a chunk read itself, and
// forwards an upload that needs the node's stamping to bee.
func TestServeRoutesBySeam(t *testing.T) {
	addr := swarm.RandAddress(t)
	data := []byte{8, 0, 0, 0, 0, 0, 0, 0, 'b', 'e', 'e'}
	chunks := &fakeChunks{chunks: map[string][]byte{addr.String(): data}}

	forwarded := make(chan string, 1)
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded <- r.Method + " " + r.URL.Path
		w.WriteHeader(http.StatusTeapot)
	}))
	defer bee.Close()

	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, strings.TrimPrefix(bee.URL, "http://"))
	cfg.Set(optionVerbosity, "silent")
	s := &Server{}
	if err := s.Serve(t.Context(), cfg, chunks); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	base := "http://" + s.Addr()

	resp, err := httpGet(t, base+"/chunks/"+addr.String())
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != string(data) {
		t.Fatalf("GET /chunks: status %d, body %x; want 200 and the chunk", resp.StatusCode, body)
	}
	select {
	case got := <-forwarded:
		t.Fatalf("GET /chunks went to bee: %s", got)
	default:
	}

	resp, err = httpPost(t, base+"/bytes", "application/octet-stream", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	select {
	case req := <-forwarded:
		if req != "POST /bytes" || resp.StatusCode != http.StatusTeapot {
			t.Fatalf("POST /bytes: bee got %s, the client got %d", req, resp.StatusCode)
		}
	default:
		t.Fatal("POST /bytes, which needs the node's stamping, was not forwarded to bee")
	}
}
