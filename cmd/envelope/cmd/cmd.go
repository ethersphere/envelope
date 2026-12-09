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
)

// NewCommand returns bee's root command with the envelope mounted onto it.
func NewCommand() (*beecmd.Command, error) {
	c, err := beecmd.NewCommand(
		beecmd.WithExtraCommands(extraCommands()...),
		beecmd.WithCommandFlags("start", envapi.Flags),
		beecmd.WithPostNodeStart(envapi.Start),
	)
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
