// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/spf13/viper"
)

// Serve runs the envelope as its own process, with the node's chunk service
// reached over the chunk RPC (chunks) and every other node seam left to
// bee's API. It opens the port, serves the routes that need only the chunk
// service itself, and forwards the rest to bee, and returns once the port
// is open. The routes that need another seam go to bee, as they do in the
// embedded envelope while a seam is missing. Stop ends it.
func (s *Server) Serve(ctx context.Context, cfg *viper.Viper, chunks node.Chunks) error {
	if _, err := s.listen(ctx, cfg); err != nil {
		return err
	}
	api := s.newAPI(cfg)
	delay := s.noPeerRetry
	if delay == 0 {
		delay = noPeerRetryDelay
	}
	// Measured under the wait for peers, as in the embedded envelope.
	measured := measuredChunks{Chunks: chunks, metrics: api.metrics, transport: transportGRPC}
	api.chunks = waitForPeers{Chunks: measured, delay: delay}
	api.rpc = measured
	resolver, err := newResolver(cfg, api.logger)
	if err != nil {
		return err
	}
	api.resolver = resolver
	s.mu.Lock()
	s.resolver = resolver
	s.mu.Unlock()
	if s.use(api) {
		api.logger.Info("envelope api serving the node over the chunk rpc")
	}
	return nil
}

// Addr returns the address the envelope's port listens on, once it does.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}
