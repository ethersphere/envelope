// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package cmd builds the envelope's command line: bee's commands, with the
// envelope's flags, hooks and subcommands mounted onto them.
package cmd

import (
	"fmt"

	beecmd "github.com/ethersphere/bee/v2/cmd/bee/cmd"
	"github.com/ethersphere/envelope/internal/envapi"
	"github.com/ethersphere/envelope/internal/stamping"
)

// NewCommand returns bee's root command with the envelope mounted onto it.
// Extra options, such as arguments and outputs for tests, are applied after
// the envelope's own.
func NewCommand(opts ...beecmd.Option) (*beecmd.Command, error) {
	srv := &envapi.Server{}
	c, err := beecmd.NewCommand(append([]beecmd.Option{
		beecmd.WithExtraCommands(extraCommands()...),
		beecmd.WithCommandFlags("start", envapi.Flags),
		// printconfig lists and validates the same keys as start.
		beecmd.WithCommandFlags("printconfig", envapi.Flags),
		beecmd.WithPreNodeStart(srv.PreStart),
		beecmd.WithPostNodeStart(srv.Start),
		// Stop the envelope's API before the node closes the stamping state
		// its requests use.
		beecmd.WithPreNodeShutdown(srv.Stop),
		beecmd.WithOpenStamping(stamping.Open),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("build command: %w", err)
	}
	return c, nil
}

// Execute parses the command line and runs the selected command.
func Execute() error {
	c, err := NewCommand()
	if err != nil {
		return err
	}
	return c.Execute()
}
