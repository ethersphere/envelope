// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package cmd

import (
	"fmt"

	"github.com/spf13/cobra"
)

// extraCommands returns the envelope's own top-level commands, mounted onto
// bee's root command.
func extraCommands() []*cobra.Command {
	return []*cobra.Command{
		{
			Use:   "envelope-info",
			Short: "Print envelope embedding information",
			RunE: func(cmd *cobra.Command, args []string) error {
				_, err := fmt.Fprintln(cmd.OutOrStdout(),
					"envelope: bee is embedded in-process as a Go module")
				return err
			},
		},
	}
}
