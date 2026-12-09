// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/spf13/viper"
)

func TestParseVerbosity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		verbosity string
		want      log.Level
		silent    bool
	}{
		{"0", log.VerbosityNone, true},
		{"silent", log.VerbosityNone, true},
		{"error", log.VerbosityError, false},
		{"2", log.VerbosityWarning, false},
		{"info", log.VerbosityInfo, false},
		{"debug", log.VerbosityDebug, false},
		{"5", log.VerbosityDebug + 1, false},
	}
	for _, tc := range tests {
		level, silent, err := parseVerbosity(tc.verbosity)
		if err != nil {
			t.Fatalf("verbosity %q: %v", tc.verbosity, err)
		}
		if level != tc.want || silent != tc.silent {
			t.Errorf("verbosity %q: got (%v, %v), want (%v, %v)", tc.verbosity, level, silent, tc.want, tc.silent)
		}
	}
}

func TestNewLoggerSilent(t *testing.T) {
	t.Parallel()

	cfg := viper.New()
	cfg.Set(optionVerbosity, "silent")
	l, err := newLogger(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if l != log.Noop {
		t.Fatal("silent verbosity should return the no-op logger")
	}
}

func TestNewLoggerUnknownVerbosity(t *testing.T) {
	t.Parallel()

	cfg := viper.New()
	cfg.Set(optionVerbosity, "loud")
	if _, err := newLogger(cfg); err == nil {
		t.Fatal("expected an error for an unknown verbosity")
	}
}
