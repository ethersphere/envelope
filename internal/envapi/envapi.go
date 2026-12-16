// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package envapi is the envelope's HTTP API. It serves bee's whole API on
// its own port: the routes it has ported (chunk, SOC and data reads and
// uploads, ACT on /bytes, grantee lists, stewardship, tags, stamp signing, the stamp and batch reads and
// writes) in-process, with the embedded node's services and stamping state,
// and every other request by forwarding it to bee's API unchanged.
package envapi

import (
	"context"
	"errors"
	"fmt"
	stdlog "log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const (
	optionEnvelopeAPIAddr = "envelope-api-addr"
	// defaultEnvelopeAPIAddr listens on loopback only, like bee's own
	// --api-addr: the envelope forwards bee's whole API, including wallet,
	// stake and withdraw endpoints.
	defaultEnvelopeAPIAddr = "127.0.0.1:1733"

	// optionCORSAllowedOrigins is bee's CORS option; the envelope applies it
	// to the routes it serves itself, as bee does to its own.
	optionCORSAllowedOrigins = "cors-allowed-origins"

	shutdownTimeout = 5 * time.Second

	// beeAPIVersion is the path prefix bee also serves its API under
	// (pkg/api apiVersion): /v1/chunks is /chunks.
	beeAPIVersion = "v1"

	// Server timeouts match bee's API server.
	readHeaderTimeout = 3 * time.Second
	idleTimeout       = 30 * time.Second
)

type Api struct {
	logger log.Logger
	beeURL *url.URL        // base URL of the bee API that proxied routes forward to
	chunks node.RPCService // in-process access to the node's netstore; nil when no node
	// stamping is the node's stamping state, for uploads the envelope stamps
	// itself; nil when no node.
	stamping *node.Stamping
	// uploads is the node's upload store and tags, for deferred and pinned
	// uploads; nil when no node.
	uploads node.Uploads
	// stewardship is the node's network retrievability check, for
	// GET /stewardship; nil when no node.
	stewardship node.Stewardship
	// access is the node's access control, for ACT uploads and downloads;
	// nil when no node.
	access *node.AccessControl
	// batches sends the batch transactions (buy, topup, dilute); nil
	// without a node or a chain.
	batches *batchWrites

	corsAllowedOrigins []string // origins allowed to read the envelope's own routes
}

// Flags registers the envelope's flags onto bee's start command.
func Flags(fs *pflag.FlagSet) {
	fs.String(optionEnvelopeAPIAddr, defaultEnvelopeAPIAddr, "envelope API listen address (e.g. 0.0.0.0:1733 for all interfaces)")
}

// Server is the envelope's HTTP API. Its Start and Stop are bee's
// post-node-start and pre-node-shutdown hooks.
type Server struct {
	mu  sync.Mutex
	srv *http.Server // nil until started
}

// Start is the post-node-start hook. It boots the envelope's HTTP API in a
// background goroutine bound to ctx and returns promptly, per the
// WithPostNodeStart contract. A listen failure is returned synchronously so the
// node start aborts cleanly.
func (s *Server) Start(ctx context.Context, b *node.Bee, cfg *viper.Viper) error {
	_, err := s.start(ctx, b, cfg)
	return err
}

// Stop is the pre-node-shutdown hook. It stops the envelope's HTTP API and
// waits, up to shutdownTimeout, for the requests it is serving: they use the
// node's stamping state, which the node closes once Stop returns. A stamp
// issued after the node saved its stamp issuers would not be counted, and
// the next start would hand out its index again.
func (s *Server) Stop() error {
	s.mu.Lock()
	srv := s.srv
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		return fmt.Errorf("envelope api shutdown: %w", err)
	}
	return nil
}

// start performs the listen+serve and returns the bound address. It is the
// testable core of Start: tests drive it with a nil node and an ephemeral port.
func (s *Server) start(ctx context.Context, b *node.Bee, cfg *viper.Viper) (string, error) {
	logger, err := newLogger(cfg)
	if err != nil {
		return "", err
	}
	addr := cfg.GetString(optionEnvelopeAPIAddr)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return "", fmt.Errorf("envelope api listen on %q: %w", addr, err)
	}
	beeURL, err := beeAPIURL(cfg)
	if err != nil {
		_ = ln.Close()
		return "", err
	}
	api := &Api{
		logger:             logger,
		beeURL:             beeURL,
		corsAllowedOrigins: cfg.GetStringSlice(optionCORSAllowedOrigins),
	}
	if b != nil {
		api.chunks = b.RPCService
		api.stamping = b.Stamping
		api.uploads = b.Uploads
		api.stewardship = b.Stewardship
		api.access = b.AccessControl
		api.batches = newBatchWrites(b.Stamping)
	}
	srv := &http.Server{
		Handler:           api.newRouter(),
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          newErrorLog(logger, "envelope api server"),
	}

	s.mu.Lock()
	s.srv = srv
	s.mu.Unlock()

	// Also shut down when ctx ends, for runs that stop without Stop.
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(err, "envelope api server failed")
		}
	}()

	logger.Info("envelope api listening", "address", ln.Addr().String())
	return ln.Addr().String(), nil
}

// newErrorLog returns a standard library logger that sends each line to the
// envelope logger as an error with the given message. It is used for the
// errors net/http reports on its own: the HTTP server's (bad TLS handshakes,
// accept errors, panics in handlers; bee writes these to its log sink
// unconditionally, so they are errors here too) and the bee proxy's (a bee
// response cut while its body is copied to the client).
func newErrorLog(logger log.Logger, msg string) *stdlog.Logger {
	return stdlog.New(&errorLogWriter{logger: logger, msg: msg}, "", 0)
}

type errorLogWriter struct {
	logger log.Logger
	msg    string
}

func (w *errorLogWriter) Write(p []byte) (int, error) {
	w.logger.Error(nil, w.msg, "error", strings.TrimSpace(string(p)))
	return len(p), nil
}
