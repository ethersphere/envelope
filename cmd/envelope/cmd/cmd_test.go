// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package cmd_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2"
	beecmd "github.com/ethersphere/bee/v2/cmd/bee/cmd"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/envelope/cmd/envelope/cmd"
)

// TestPrintConfigEnvelopeAddr checks that printconfig knows the envelope's
// flag and reads it from the default, a config file and the environment, in
// bee's order of precedence.
func TestPrintConfigEnvelopeAddr(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "envelope.yaml")
	if err := os.WriteFile(cfgFile, []byte("envelope-api-addr: 127.0.0.1:31888\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		args []string
		env  string
		want string
	}{
		{"default", nil, "", "127.0.0.1:1733"},
		{"config file", []string{"--config", cfgFile}, "", "127.0.0.1:31888"},
		{"env over config file", []string{"--config", cfgFile}, "127.0.0.1:31999", "127.0.0.1:31999"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BEE_ENVELOPE_API_ADDR", tc.env)
			if tc.env == "" {
				if err := os.Unsetenv("BEE_ENVELOPE_API_ADDR"); err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			c, err := cmd.NewCommand(
				beecmd.WithHomeDir(t.TempDir()),
				beecmd.WithArgs(append([]string{"printconfig"}, tc.args...)...),
				beecmd.WithOutput(&out),
				beecmd.WithErrorOutput(&out),
			)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Execute(); err != nil {
				t.Fatalf("printconfig: %v\n%s", err, out.String())
			}
			if want := "envelope-api-addr: " + tc.want + "\n"; !strings.Contains(out.String(), want) {
				t.Fatalf("printconfig output lacks %q:\n%s", want, out.String())
			}
		})
	}
}

// TestPrintConfigUploadStore checks the option for the envelope's own upload
// store: off by default, and read from the environment.
func TestPrintConfigUploadStore(t *testing.T) {
	for _, want := range []string{"false", "true"} {
		if want == "true" {
			t.Setenv("BEE_ENVELOPE_UPLOAD_STORE", want)
		}
		var out bytes.Buffer
		c, err := cmd.NewCommand(
			beecmd.WithHomeDir(t.TempDir()),
			beecmd.WithArgs("printconfig"),
			beecmd.WithOutput(&out),
			beecmd.WithErrorOutput(&out),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Execute(); err != nil {
			t.Fatalf("printconfig: %v\n%s", err, out.String())
		}
		if line := "envelope-upload-store: " + want + "\n"; !strings.Contains(out.String(), line) && !strings.Contains(out.String(), "envelope-upload-store: \""+want+"\"\n") {
			t.Fatalf("printconfig output lacks %q:\n%s", line, out.String())
		}
	}
}

// TestEnvelopeInfo checks that envelope-info names the envelope build and the
// embedded bee version.
func TestEnvelopeInfo(t *testing.T) {
	var out bytes.Buffer
	c, err := cmd.NewCommand(
		beecmd.WithHomeDir(t.TempDir()),
		beecmd.WithArgs("envelope-info"),
		beecmd.WithOutput(&out),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"envelope: ", "bee: " + bee.Version + " "} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("envelope-info output lacks %q:\n%s", want, out.String())
		}
	}
}

// TestStartPortAnswersWhileNodeStarts checks that envelope start opens the
// envelope's port before the node is built, so that clients reach bee's
// answers through it while the node starts, and that the port closes when
// the node's build ends.
func TestStartPortAnswersWhileNodeStarts(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	envAddr := ln.Addr().String()
	_ = ln.Close()

	buildErr := errors.New("stop the build here")
	var pingDuringBuild string
	c, err := cmd.NewCommand(
		beecmd.WithHomeDir(t.TempDir()),
		beecmd.WithArgs("start",
			"--data-dir", t.TempDir(),
			"--password", "test",
			"--mainnet=false",
			"--network-id", "10",
			"--node-mode", "ultra-light",
			"--bootnode", "",
			"--api-addr", "127.0.0.1:0",
			"--p2p-addr", "127.0.0.1:0",
			"--envelope-api-addr", envAddr,
			"--verbosity", "0",
		),
		beecmd.WithOutput(io.Discard),
		// The node opens its stamping state while it is built: the port must
		// already answer then.
		beecmd.WithOpenStamping(func(node.StampingParams) (storage.Store, postage.Service, error) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+envAddr+"/envelope/ping", nil)
			if err != nil {
				return nil, nil, err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				pingDuringBuild = err.Error()
				return nil, nil, buildErr
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			pingDuringBuild = strings.TrimSpace(string(body))
			return nil, nil, buildErr
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Execute()

	if pingDuringBuild != "pong" {
		t.Fatalf("GET /envelope/ping while the node was built: %q, want pong", pingDuringBuild)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", envAddr)
		if err != nil {
			return
		}
		_ = conn.Close()
		if time.Now().After(deadline) {
			t.Fatal("the envelope's port still open after the node's build ended")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
