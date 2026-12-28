// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package cmd

import (
	"fmt"
	"runtime/debug"

	"github.com/ethersphere/bee/v2"
	"github.com/spf13/cobra"
)

// extraCommands returns the envelope's own top-level commands, mounted onto
// bee's root command.
func extraCommands() []*cobra.Command {
	return []*cobra.Command{
		{
			Use:   "envelope-info",
			Short: "Print the envelope build and the bee version it embeds",
			RunE: func(cmd *cobra.Command, args []string) error {
				_, err := fmt.Fprintf(cmd.OutOrStdout(),
					"envelope: %s\nbee: %s (embedded in-process as a Go module)\n",
					envelopeRevision(), bee.Version)
				return err
			},
		},
		serveCmd(),
	}
}

// envelopeRevision returns the envelope's git commit as Go recorded it at
// build time, with "-dirty" for uncommitted changes, or "unknown" when the
// build carries no version control information.
func envelopeRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	var rev, modified string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			modified = s.Value
		}
	}
	if rev == "" {
		return "unknown"
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if modified == "true" {
		rev += "-dirty"
	}
	return rev
}
