// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package cmd_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2"
	beecmd "github.com/ethersphere/bee/v2/cmd/bee/cmd"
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
