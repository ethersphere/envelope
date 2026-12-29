// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package envapi is the envelope's HTTP API. It serves bee's whole API on
// its own port: the routes it has ported (chunk, SOC and data reads and
// uploads, the chunk stream, downloads by ENS name or CID, ACT on /bytes and /bzz downloads,
// feed manifests, grantee lists, stewardship, tags, stamp signing, the
// stamp and batch reads and writes) in-process, with the embedded node's services and
// stamping state, and every other request by forwarding it to bee's API
// unchanged.
package envapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploads"
	"github.com/ethersphere/envelope/internal/uploadstore"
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
	// metrics are the envelope's own metrics; nil records them nowhere.
	metrics *metrics
	beeURL  *url.URL    // base URL of the bee API that proxied routes forward to
	chunks  node.Chunks // in-process access to the node's netstore; nil when no node
	// rpc is the node's RPC service without the wait for peers, for PSS
	// sends, which bee fails at once without peers; nil when no node.
	rpc node.Chunks
	// overlay is the node's overlay address, to tell its own receipts.
	overlay swarm.Address
	// stabilized reports whether the node is past its startup warmup.
	stabilized func() bool
	// stamping is the node's stamping state, for uploads the envelope stamps
	// itself; nil when no node.
	stamping *node.Stamping
	// uploads is the upload store and tags, for deferred and pinned uploads:
	// the node's or, if the envelope has its own, the two joined; nil when
	// no node.
	uploads node.Uploads
	// ownStore is the envelope's own upload store; nil when it has none.
	ownStore *uploadstore.Store
	// pins is the node's pin store, for the pin API; nil when no node.
	pins node.Pinning
	// cache puts chunks in the node's cache: the chunks that reads recover
	// from parity go there, as in bee, so a later read finds them; nil when
	// no node.
	cache storage.Putter
	// pinCheckAll is set while a GET /pins/check of every pin runs.
	pinCheckAll atomic.Bool
	// stewardship is the node's network retrievability check, for
	// GET /stewardship; nil when no node.
	stewardship node.Stewardship
	// access is the node's access control, for ACT uploads and downloads;
	// nil when no node.
	access *node.AccessControl
	// batches sends the batch transactions (buy, topup, dilute); nil
	// without a node or a chain.
	batches *batchWrites
	// resolver resolves the ENS names and CIDs of downloads; nil when no
	// node.
	resolver nameResolver

	corsAllowedOrigins []string // origins allowed to read the envelope's own routes

	// gate ends stamping when the envelope stops; nil never closes.
	gate *stampGate
	// streams ends the chunk streams when the envelope stops; nil never
	// ends one.
	streams *streamSet

	// pushSlotsCh bounds the direct pushes running at once, across uploads
	// (see pushSlots).
	pushSlotsOnce sync.Once
	pushSlotsCh   chan struct{}
}

// Flags registers the envelope's flags onto bee's start command.
func Flags(fs *pflag.FlagSet) {
	fs.String(optionEnvelopeAPIAddr, defaultEnvelopeAPIAddr, "envelope API listen address (e.g. 0.0.0.0:1733 for all interfaces)")
	fs.Bool(optionEnvelopeUploadStore, false, "keep new deferred uploads in the envelope's own store, in the data directory, instead of the node's")
}

// Server is the envelope's HTTP API. Its PreStart, Start and Stop are bee's
// pre-node-start, post-node-start and pre-node-shutdown hooks.
type Server struct {
	mu   sync.Mutex
	srv  *http.Server // nil until listening
	gate *stampGate   // the API's stamping, closed by Stop
	// streams are the API's chunk streams, ended first by Stop.
	streams *streamSet
	// resolver is closed by Stop, once no request uses it; nil when no node.
	resolver io.Closer
	// uploads is the envelope's own upload store and queue, closed by Stop
	// once no request uses them; nil when it has none.
	uploads *ownUploads
	// router serves the requests: until the node is up, one that forwards
	// everything to bee; then the full one (use).
	router atomic.Pointer[http.Handler]
	// addr, logger and beeURL are set by listen, for start and newAPI.
	addr   string
	logger log.Logger
	beeURL *url.URL
	// metrics is shared by the routers; set by the first newAPI.
	metrics *metrics
	// stopped is set by Stop: a router built after it is not used.
	stopped bool

	running atomic.Int64  // requests being handled
	timeout time.Duration // for each stage of Stop; zero is shutdownTimeout
	// noPeerRetry is how long a put waits for peers before it tries again;
	// zero is noPeerRetryDelay.
	noPeerRetry time.Duration

	stopOnce sync.Once
	stopErr  error
}

// PreStart is the pre-node-start hook. It opens the envelope's port before
// the node is built, so that the port answers while the node starts, which
// can take long (funding the chequebook, syncing postage): every request goes
// to bee's API, which answers from the start, as a client of bee's port gets.
// It serves in a background goroutine bound to ctx and returns promptly; a
// listen failure is returned, so the node doesn't start.
func (s *Server) PreStart(ctx context.Context, cfg *viper.Viper) error {
	_, err := s.listen(ctx, cfg)
	return err
}

// Start is the post-node-start hook. It moves the routes the envelope serves
// itself in-process, with the running node, and returns promptly, per the
// WithPostNodeStart contract. Without PreStart it first opens the port; a
// listen failure is returned synchronously so the node start aborts cleanly.
func (s *Server) Start(ctx context.Context, b *node.Bee, cfg *viper.Viper) error {
	_, err := s.start(ctx, b, cfg)
	return err
}

// Stop is the pre-node-shutdown hook. It stops the envelope's HTTP API
// before the node closes its stamping state: a stamp issued after the node
// saved its stamp issuers would not be counted, and the next start would
// hand out its index again.
//
// Stop ends the chunk streams (bee's "node shutting down" close frame) and
// waits up to the timeout for them. It then waits up to the timeout for the
// requests being served to finish, then
// closes the stamp gate, so no stamp is issued once it returns. Requests
// still running then have their connection closed, which also cancels their
// context, and Stop waits up to the timeout again for their handlers to
// return. Last, it stops the envelope's own upload queue, which uses the node,
// and closes its store. Calls after the first return its result.
func (s *Server) Stop() error {
	s.mu.Lock()
	srv := s.srv
	s.stopped = true
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	s.stopOnce.Do(func() { s.stopErr = s.stop(srv) })
	return s.stopErr
}

func (s *Server) stop(srv *http.Server) error {
	timeout := s.timeout
	if timeout == 0 {
		timeout = shutdownTimeout
	}
	// The router in use can't change now (stopped is set): its stamp gate
	// and chunk streams are the ones to close.
	s.mu.Lock()
	gate, streams, uploads := s.gate, s.streams, s.uploads
	s.mu.Unlock()
	// The server's shutdown doesn't wait for hijacked connections: end the
	// chunk streams first, with bee's close frame.
	streams.close(timeout)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := srv.Shutdown(ctx)
	gate.close()
	if err == nil {
		s.closeResolver()
		return closeUploads(uploads)
	}

	// Requests are still running: end them. They can issue no stamp now.
	_ = srv.Close()
	deadline := time.Now().Add(timeout)
	for s.running.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	s.closeResolver()
	closeErr := closeUploads(uploads)
	if n := s.running.Load(); n > 0 {
		return errors.Join(fmt.Errorf("envelope api shutdown: %w: %d requests still running", err, n), closeErr)
	}
	return errors.Join(fmt.Errorf("envelope api shutdown: %w", err), closeErr)
}

func closeUploads(u *ownUploads) error {
	if err := u.close(); err != nil {
		return fmt.Errorf("envelope api shutdown: close upload store: %w", err)
	}
	return nil
}

// closeResolver closes the name resolver's ENS connections. A request still
// running after Stop's timeout fails to resolve a name, and goes to bee.
func (s *Server) closeResolver() {
	s.mu.Lock()
	resolver := s.resolver
	s.mu.Unlock()
	if resolver != nil {
		_ = resolver.Close()
	}
}

// start opens the port unless PreStart did, then serves the node's routes,
// and returns the bound address. It is the testable core of Start: tests
// drive it with a nil node, which leaves every route to bee, and an
// ephemeral port.
func (s *Server) start(ctx context.Context, b *node.Bee, cfg *viper.Viper) (string, error) {
	if err := checkSeams(b); err != nil {
		return "", err
	}
	s.mu.Lock()
	srv := s.srv
	s.mu.Unlock()
	if srv == nil {
		if _, err := s.listen(ctx, cfg); err != nil {
			return "", err
		}
	}
	if b != nil {
		if err := s.serveNode(b, cfg); err != nil {
			return "", err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr, nil
}

// listen opens the envelope's port and serves it, in a background goroutine
// bound to ctx, with a router that forwards every request to bee.
func (s *Server) listen(ctx context.Context, cfg *viper.Viper) (string, error) {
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
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.running.Add(1)
			defer s.running.Add(-1)
			(*s.router.Load()).ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          newErrorLog(logger, "envelope api server"),
	}

	s.mu.Lock()
	s.srv = srv
	s.addr = ln.Addr().String()
	s.logger = logger
	s.beeURL = beeURL
	s.mu.Unlock()
	// No node yet: every route the envelope serves goes to bee.
	s.use(s.newAPI(cfg), nil)

	// Also stop when ctx ends, for runs that stop without Stop, and for a
	// node that is never built, whose pre-node-shutdown hook doesn't run.
	go func() {
		<-ctx.Done()
		_ = s.Stop()
	}()

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(err, "envelope api server failed")
		}
	}()

	logger.Info("envelope api listening", "address", ln.Addr().String())
	return ln.Addr().String(), nil
}

// newAPI returns an API that forwards to bee, without the node's services.
func (s *Server) newAPI(cfg *viper.Viper) *Api {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metrics == nil {
		s.metrics = newMetrics()
	}
	return &Api{
		logger:             s.logger,
		metrics:            s.metrics,
		beeURL:             s.beeURL,
		corsAllowedOrigins: cfg.GetStringSlice(optionCORSAllowedOrigins),
		gate:               &stampGate{},
		streams:            newStreamSet(),
	}
}

// serveNode switches the port to the router that serves the envelope's
// routes in-process with the node's services.
func (s *Server) serveNode(b *node.Bee, cfg *viper.Viper) error {
	api := s.newAPI(cfg)
	delay := s.noPeerRetry
	if delay == 0 {
		delay = noPeerRetryDelay
	}
	// Measured under the wait for peers, so the wait is not counted as time
	// in the node.
	chunks := measuredChunks{Chunks: b.Chunks, metrics: api.metrics, transport: transportInProcess}
	api.chunks = waitForPeers{Chunks: chunks, delay: delay}
	api.rpc = chunks
	api.overlay = b.Overlay
	api.stabilized = b.Stabilized
	api.stamping = b.Stamping
	api.uploads = b.Uploads
	api.pins = b.Pinning
	api.cache = b.Cache
	api.stewardship = b.Stewardship
	api.access = b.AccessControl
	api.batches = newBatchWrites(b.Stamping)
	resolver, err := newResolver(cfg, api.logger)
	if err != nil {
		return err
	}
	api.resolver = resolver
	s.mu.Lock()
	s.resolver = resolver
	s.mu.Unlock()

	own, err := openOwnUploads(b, chunks, cfg, api.logger)
	if err != nil {
		return err
	}
	if own != nil {
		if err := api.metrics.register(own.queue.Metrics()...); err != nil {
			return errors.Join(err, own.close())
		}
		api.ownStore = own.store
		api.chunks = waitingFirst{Chunks: api.chunks, store: own.store, logger: api.logger}
		api.uploads = uploads.New(uploads.Options{
			Own:           own.store,
			Node:          b.Uploads,
			Pins:          b.Pinning,
			NewTagsInNode: !cfg.GetBool(optionEnvelopeUploadStore),
		})
	}
	if !s.use(api, own) {
		return own.close()
	}
	api.logger.Info("envelope api serving the node", "own_upload_store", own != nil)
	return nil
}

// use makes api's router the one that serves the port, with its stamp gate,
// chunk streams and own uploads, if any, the ones Stop closes. It reports false, and changes
// nothing, once Stop has run.
func (s *Server) use(api *Api, own *ownUploads) bool {
	router := api.newRouter()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return false
	}
	s.gate = api.gate
	s.streams = api.streams
	s.uploads = own
	s.router.Store(&router)
	return true
}

// checkSeams returns an error naming each bee seam the envelope serves from
// that the node left nil. Without it the envelope would forward those routes
// to bee instead of serving them, and nothing would show it. A nil node is
// for tests that only exercise the proxy.
func checkSeams(b *node.Bee) error {
	if b == nil {
		return nil
	}
	var missing []string
	for _, s := range []struct {
		name string
		nil  bool
	}{
		{"Chunks", b.Chunks == nil},
		{"Overlay", b.Overlay.IsZero()},
		{"Stabilized", b.Stabilized == nil},
		{"Stamping", b.Stamping == nil},
		{"Uploads", b.Uploads == nil},
		{"Pinning", b.Pinning == nil},
		{"Cache", b.Cache == nil},
		{"Stewardship", b.Stewardship == nil},
		{"AccessControl", b.AccessControl == nil},
	} {
		if s.nil {
			missing = append(missing, s.name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("envelope api: the node has no %s: bee is too old or misbuilt for this envelope", strings.Join(missing, ", "))
	}
	return nil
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
