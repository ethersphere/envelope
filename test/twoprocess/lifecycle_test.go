// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package twoprocess_test

import (
	"io/fs"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"
)

// TestEnvelopeStartsFirst starts the envelope before bee: its port answers
// with errors until bee runs, then it serves without a restart.
func TestEnvelopeStartsFirst(t *testing.T) {
	t.Parallel()
	p := newPair(t)

	p.startEnvelope()
	p.wantDown()

	p.startBee()
	p.waitServed()
}

// TestBeeKilled kills bee during a request: the request ends, the envelope
// stays up and answers with errors, and it serves again once bee is back on
// the socket the killed node left behind.
func TestBeeKilled(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.startBee()
	p.startEnvelope()
	p.waitServed()

	// Without peers, bee looks for a missing /bytes root for about 0.9 s.
	status := make(chan int, 1)
	go func() {
		code, err := p.get("/bytes/" + missingAddr)
		if err != nil {
			t.Errorf("request in flight when bee was killed: %v", err)
		}
		status <- code
	}()
	time.Sleep(200 * time.Millisecond)
	p.bee.kill()
	if code := <-status; code < http.StatusInternalServerError {
		t.Errorf("request in flight when bee was killed: status %d, want 5xx", code)
	}
	p.wantDown()

	if info, err := os.Lstat(p.socket); err != nil || info.Mode()&fs.ModeSocket == 0 {
		t.Fatalf("the killed node left no socket (%v): the restart below would not test a stale one", err)
	}
	p.startBee()
	p.waitServed()
}

// TestBeeKilledUnderLoad kills and restarts bee twice while clients keep
// sending requests: the envelope answers every one of them.
func TestBeeKilledUnderLoad(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.startBee()
	p.startEnvelope()
	p.waitServed()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range loadWorkers {
		// One path calls the chunk RPC, the other is forwarded to bee's API.
		path := "/chunks/" + missingAddr
		if i%2 == 1 {
			path = "/addresses"
		}
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
				if _, err := p.get(path); err != nil {
					t.Errorf("the envelope did not answer: %v", err)
					return
				}
			}
		})
	}
	for range 2 {
		time.Sleep(300 * time.Millisecond)
		p.bee.kill()
		time.Sleep(300 * time.Millisecond)
		p.startBee()
		p.waitServed()
	}
	close(stop)
	wg.Wait()
	p.envelope.wantRunning()
}

// TestErrorsAsBee checks that a node error crosses the socket with what the
// envelope needs to answer as bee's own API does. The node has no peers, so
// both say that missing content is not available (503).
func TestErrorsAsBee(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.startBee()
	p.startEnvelope()
	p.waitServed()

	for _, path := range []string{"/chunks/", "/bytes/", "/bzz/", "/soc/" + missingAddr[:40] + "/"} {
		path += missingAddr
		wantStatus, wantBody, err := fetch(p.beeAddr, path)
		if err != nil {
			t.Fatalf("GET %s on bee: %v", path, err)
		}
		status, body, err := p.fetch(path)
		if err != nil {
			t.Fatalf("GET %s on the envelope: %v", path, err)
		}
		if status != wantStatus || body != wantBody {
			t.Errorf("GET %s: got %d %s, want bee's %d %s", path, status, body, wantStatus, wantBody)
		}
	}
}

// TestBeeStops stops bee first: it exits cleanly with the envelope still
// connected and removes its socket, and the envelope stays up.
func TestBeeStops(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.startBee()
	p.startEnvelope()
	p.waitServed()

	p.bee.stop()
	if _, err := os.Lstat(p.socket); !os.IsNotExist(err) {
		t.Errorf("the socket is still there after bee stopped (%v)", err)
	}
	p.wantDown()
}

// TestEnvelopeStops stops the envelope first: it exits cleanly, bee keeps
// running, and a new envelope serves from the same node.
func TestEnvelopeStops(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.startBee()
	p.startEnvelope()
	p.waitServed()

	p.envelope.stop()
	p.bee.wantRunning()
	if status, _, err := fetch(p.beeAddr, "/readiness"); err != nil || status != http.StatusOK {
		t.Fatalf("bee after the envelope stopped: status %d, %v; want 200", status, err)
	}

	p.startEnvelope()
	p.waitServed()
}
