// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/ethersphere/envelope/internal/chunkrpc"
	"github.com/ethersphere/envelope/internal/envapi"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

// The configuration keys of serve, the same as bee's and the envelope's
// start use for the same settings.
const (
	keyEnvelopeAPIAddr    = "envelope-api-addr"
	keyAPIAddr            = "api-addr"
	keyCORSAllowedOrigins = "cors-allowed-origins"
	keyResolverOptions    = "resolver-options"
	keyVerbosity          = "verbosity"
)

// serveCmd returns the command that runs the envelope as its own process,
// next to a bee node that serves the chunk RPC. It starts no node and reads
// no bee configuration: only its own flags.
func serveCmd() *cobra.Command {
	var socket string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the envelope API as its own process, next to a bee node",
		Long: `Run the envelope API as its own process, next to a bee node started with
--chunk-socket. The envelope calls the node's chunk RPC on that socket for
Get and Put, and forwards every other request to the node's API. The port
opens at once; until the node serves the socket, the requests that need it
fail, and the forwarded ones answer 502.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if socket == "" {
				return errors.New("--chunk-socket is required: the unix socket of the node's chunk RPC")
			}
			client, err := chunkrpc.Dial(socket)
			if err != nil {
				return err
			}
			defer client.Close()

			flags := cmd.Flags()
			cfg := viper.New()
			cfg.Set(keyEnvelopeAPIAddr, flags.Lookup(keyEnvelopeAPIAddr).Value.String())
			cfg.Set(keyAPIAddr, flags.Lookup(keyAPIAddr).Value.String())
			cfg.Set(keyVerbosity, flags.Lookup(keyVerbosity).Value.String())
			cors, _ := flags.GetStringSlice(keyCORSAllowedOrigins)
			cfg.Set(keyCORSAllowedOrigins, cors)
			resolvers, _ := flags.GetStringSlice(keyResolverOptions)
			cfg.Set(keyResolverOptions, resolvers)

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			srv := &envapi.Server{}
			if err := srv.Serve(ctx, cfg, client); err != nil {
				return err
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "envelope api listening on %s\n", srv.Addr())
			<-ctx.Done()
			return srv.Stop()
		},
	}
	cmd.Flags().StringVar(&socket, "chunk-socket", "", "unix socket of the node's chunk RPC (required)")
	cmd.Flags().String(keyEnvelopeAPIAddr, "127.0.0.1:1733", "envelope API listen address")
	cmd.Flags().String(keyAPIAddr, "127.0.0.1:1633", "bee API address, for the requests the envelope forwards")
	cmd.Flags().StringSlice(keyCORSAllowedOrigins, nil, "origins with CORS headers (default: none)")
	cmd.Flags().StringSlice(keyResolverOptions, nil, "ENS compatible API endpoint and TLD to resolve ENS names with")
	cmd.Flags().String(keyVerbosity, "info", "log verbosity level 0=silent, 1=error, 2=warn, 3=info, 4=debug, 5=trace")
	return cmd
}
