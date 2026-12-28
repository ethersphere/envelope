// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package twoprocess_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"
	"time"
)

// The binaries under test, as test/conformance/run.sh names them. They must
// be absolute paths: go test runs in the package's directory.
const (
	envBeeBin      = "BEE_BIN"
	envEnvelopeBin = "ENVELOPE_BIN"
)

const (
	// startTimeout bounds how long a process takes to answer.
	startTimeout = 60 * time.Second
	// stopTimeout bounds a clean stop. Bee gives the RPC's calls 5 s.
	stopTimeout = 30 * time.Second
	// serveTimeout bounds how long the envelope takes to reach a bee that
	// is up again.
	serveTimeout = 15 * time.Second
	// pollDelay is the time between two tries.
	pollDelay = 100 * time.Millisecond
	// loadWorkers is how many clients send requests at once in the load test.
	loadWorkers = 16
)

// missingAddr is a valid chunk address that no one stores.
const missingAddr = "0000000000000000000000000000000000000000000000000000000000000001"

// client gives up on a request well before a test does, so a request that
// hangs while bee is down fails the test. It keeps a connection per worker of
// the load test: with the default of two, the others would open one for each
// request, and the machine runs out of ports.
var client = &http.Client{
	Timeout:   10 * time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: loadWorkers},
}

// pair is a bee node and an envelope next to it, in two processes. The node
// is ultra-light and has no peers and no chain: nothing leaves the machine.
type pair struct {
	t                *testing.T
	dir              string
	socket           string
	beeAddr, p2pAddr string
	envelopeAddr     string
	bee, envelope    *process
}

// newPair prepares a pair with its own ports and data dir, and starts
// neither process. It skips the test when the binaries are not set.
func newPair(t *testing.T) *pair {
	t.Helper()
	for _, name := range []string{envBeeBin, envEnvelopeBin} {
		if os.Getenv(name) == "" {
			t.Skipf("%s not set: run make test-two-process", name)
		}
	}
	// Not t.TempDir: with the test's name in it, the socket's path can be
	// longer than the system allows (104 bytes on macOS).
	dir, err := os.MkdirTemp("", "pair")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	addrs := freeAddrs(t, 3)
	return &pair{
		t:            t,
		dir:          dir,
		socket:       filepath.Join(dir, "chunk.sock"),
		beeAddr:      addrs[0],
		p2pAddr:      addrs[1],
		envelopeAddr: addrs[2],
	}
}

// freeAddrs returns n loopback addresses with ports nothing listens on.
func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	addrs := make([]string, 0, n)
	for range n {
		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		// Closed at the end, so the ports differ.
		defer ln.Close()
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs
}

// startBee starts the node and waits until it is ready and serves the chunk
// RPC. The node opens the socket last.
func (p *pair) startBee() {
	p.t.Helper()
	// A killed node leaves its socket, so its file alone does not say that
	// the new one listens.
	p.bee = startProcess(p.t, "bee", os.Getenv(envBeeBin), "start",
		"--data-dir", filepath.Join(p.dir, "data"), "--password", "two-process",
		"--node-mode", "ultra-light", "--bootnode", "", "--neighborhood-suggester", "",
		"--api-addr", p.beeAddr, "--p2p-addr", p.p2pAddr,
		"--chunk-socket", p.socket)
	p.bee.waitFor("the chunk RPC", startTimeout, func() bool {
		conn, err := (&net.Dialer{}).DialContext(p.t.Context(), "unix", p.socket)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
}

// startEnvelope starts the envelope and waits until its port is open.
func (p *pair) startEnvelope() {
	p.t.Helper()
	p.envelope = startProcess(p.t, "envelope", os.Getenv(envEnvelopeBin), "serve",
		"--chunk-socket", p.socket, "--api-addr", p.beeAddr,
		"--envelope-api-addr", p.envelopeAddr)
	p.envelope.waitFor("the envelope API", startTimeout, func() bool {
		conn, err := (&net.Dialer{}).DialContext(p.t.Context(), "tcp", p.envelopeAddr)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
}

// get sends a GET to the envelope and returns the status.
func (p *pair) get(path string) (int, error) {
	status, _, err := p.fetch(path)
	return status, err
}

// fetch sends a GET to the envelope and returns the status and body.
func (p *pair) fetch(path string) (int, string, error) {
	return fetch(p.envelopeAddr, path)
}

func fetch(addr, path string) (int, string, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+path, http.NoBody)
	if err != nil {
		return 0, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

// wantDown checks the envelope while bee is down: it runs, and answers both
// a request that needs the chunk RPC and one it forwards with a 5xx.
func (p *pair) wantDown() {
	p.t.Helper()
	for _, path := range []string{"/chunks/" + missingAddr, "/addresses"} {
		status, err := p.get(path)
		if err != nil {
			p.t.Fatalf("GET %s while bee is down: %v", path, err)
		}
		if status < http.StatusInternalServerError {
			p.t.Errorf("GET %s while bee is down: status %d, want 5xx", path, status)
		}
	}
	p.envelope.wantRunning()
}

// nodeAnswer matches the envelope's count of chunk reads the node answered:
// it has no peers, so it answers that a missing chunk is not available. A
// call that never reached the node is counted as "internal".
var nodeAnswer = regexp.MustCompile(`(?m)^envelope_node_call_duration_seconds_count\{op="get",result="(?:unavailable|not_found)",[^}]*\} (\d+)$`)

// waitServed waits until the envelope reaches bee both ways: the node
// answers a chunk read, and a forwarded request succeeds. The status of the
// chunk read alone does not tell the node's answer from a broken socket.
func (p *pair) waitServed() {
	p.t.Helper()
	answers := func() (string, bool) {
		status, body, err := p.fetch("/metrics")
		if err != nil || status != http.StatusOK {
			return "", false
		}
		if m := nodeAnswer.FindStringSubmatch(body); m != nil {
			return m[1], true
		}
		return "0", true
	}
	var before string
	p.envelope.waitFor("the forwarded requests", serveTimeout, func() bool {
		var ok bool
		before, ok = answers()
		return ok
	})
	p.envelope.waitFor("the node's answer over the chunk RPC", serveTimeout, func() bool {
		if _, err := p.get("/chunks/" + missingAddr); err != nil {
			return false
		}
		now, ok := answers()
		return ok && now != before
	})
	if status, err := p.get("/addresses"); err != nil || status != http.StatusOK {
		p.t.Fatalf("GET /addresses with bee up: status %d, %v; want 200", status, err)
	}
}

// process is a running binary, killed at the end of the test if it still
// runs.
type process struct {
	t    *testing.T
	name string
	cmd  *exec.Cmd
	done chan struct{} // closed once the process exited
	err  error         // how it exited; read it after done
	log  string
}

func startProcess(t *testing.T, name, bin string, args ...string) *process {
	t.Helper()
	log, err := os.CreateTemp(t.TempDir(), name+"-*.log")
	if err != nil {
		t.Fatal(err)
	}
	// Not CommandContext: a test stops its processes itself, and one still
	// running when the test ends is killed below.
	cmd := exec.Command(bin, args...) //nolint:noctx
	cmd.Stdout, cmd.Stderr = log, log
	err = cmd.Start()
	_ = log.Close()
	if err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	p := &process{t: t, name: name, cmd: cmd, done: make(chan struct{}), log: log.Name()}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		if t.Failed() {
			p.dumpLog()
		}
		_ = cmd.Process.Kill()
		<-p.done
	})
	return p
}

// kill ends the process at once, as a crash does.
func (p *process) kill() {
	p.t.Helper()
	p.wantRunning()
	if err := p.cmd.Process.Kill(); err != nil {
		p.t.Fatalf("kill %s: %v", p.name, err)
	}
	<-p.done
}

// stop asks the process to stop, as a service manager does, and checks that it exits cleanly.
func (p *process) stop() {
	p.t.Helper()
	p.wantRunning()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		p.t.Fatalf("stop %s: %v", p.name, err)
	}
	select {
	case <-p.done:
		if p.err != nil {
			p.t.Errorf("%s did not stop cleanly: %v", p.name, p.err)
		}
	case <-time.After(stopTimeout):
		p.t.Fatalf("%s still runs %s after it was asked to stop", p.name, stopTimeout)
	}
}

// wantRunning fails the test if the process exited.
func (p *process) wantRunning() {
	p.t.Helper()
	select {
	case <-p.done:
		p.t.Fatalf("%s exited: %v", p.name, p.err)
	default:
	}
}

// waitFor retries ok until it holds; the process must keep running.
func (p *process) waitFor(what string, timeout time.Duration, ok func() bool) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		p.wantRunning()
		if time.Now().After(deadline) {
			p.t.Fatalf("%s: timed out after %s waiting for %s", p.name, timeout, what)
		}
		time.Sleep(pollDelay)
	}
}

// dumpLog prints the end of the process's log.
func (p *process) dumpLog() {
	const maxLog = 4 << 10
	b, err := os.ReadFile(p.log)
	if err != nil && !os.IsNotExist(err) {
		p.t.Logf("%s log: %v", p.name, err)
	}
	if len(b) > maxLog {
		b = b[len(b)-maxLog:]
	}
	p.t.Logf("end of the %s log:\n%s", p.name, b)
}
