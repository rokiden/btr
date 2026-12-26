package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"
)

// app owns the process resources. Its lifecycle closes them in reverse acquisition order: the metrics
// server and listener, the control API server and listener, the torrent registry (dropping every session),
// the demand scheduler, the master availability tracker, the peer traffic sampler, the torrent client
// (which marks itself closed, so anacrolix's accept loop stops once Accept fails), the handshake listener
// (closing its pending sockets and its raw socket), the piece buffer, the BitTorrent listener, and then the
// data directory lock. The data directory and its retained files remain in place. The client does not close
// listeners passed to AddListener, so the handshake listener is closed explicitly, after the client.
type app struct {
	cfg         Config
	dataDir     string
	client      *torrent.Client
	buffer      *pieceBuffer
	registry    *torrentRegistry
	listener    net.Listener
	incoming    *knownHashListener
	apiListener net.Listener
	apiErr      <-chan error
	lifecycle   *lifecycle
	// metrics serves Prometheus metrics on its separately configured listener.
	metrics         *relayMetrics
	metricsListener net.Listener
	metricsErr      <-chan error
	// traffic samples per-class peer-wire traffic and counts public upload request attempts.
	traffic *peerTrafficTracker
	// availability holds each connected master's pieces. Its callbacks are installed in the client
	// configuration. It closes before the client, which waits for connections that may be waiting on it.
	availability *availabilityTracker
	// scheduler owns demand-driven piece priorities, capacity backpressure, and delivered-piece release.
	scheduler *demandScheduler

	// The global peer-data limiters, shared by every peer connection. They hold no resources to release.
	downloadLimiter *rate.Limiter
	uploadLimiter   *rate.Limiter
}

// startApp validates cfg and acquires resources. In production dataRoot must be empty and cfg.DataDir
// must name an existing dedicated directory. dataRoot is a test-only override; when non-empty it
// replaces cfg.DataDir so tests can isolate storage without mutating cfg. Relative paths are resolved
// to absolute paths. The directory is used directly without creating subdirectories or files of its
// own: its lock is acquired, all existing contents are removed recursively at startup, and the
// retained files remain after shutdown. Cleanup refuses the filesystem root, the working directory, and its
// ancestors (see cleanDataDir). On failure, every resource acquired so far is released
// before the error is returned.
func startApp(cfg Config, dataRoot string) (*app, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	life := &lifecycle{}
	fail := func(err error) (*app, error) {
		return nil, errors.Join(append([]error{err}, life.Close()...)...)
	}

	dataDir := dataRoot
	if dataDir == "" {
		dataDir = cfg.DataDir
	}
	dataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return fail(fmt.Errorf("resolve data dir: %w", err))
	}
	// Store the canonical path so every later use names the same directory the lock is taken on.
	resolved, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return fail(fmt.Errorf("data directory %s: %w", dataDir, err))
	}
	dataDir = resolved
	info, err := os.Stat(dataDir)
	if err != nil {
		return fail(fmt.Errorf("data directory %s: %w", dataDir, err))
	}
	if !info.IsDir() {
		return fail(fmt.Errorf("data directory %s is not a directory", dataDir))
	}
	// Cleanup runs on the descriptor that holds the lock, not on a path re-resolved after locking.
	dirLock, err := lockDataDir(dataDir)
	if err != nil {
		return fail(err)
	}
	life.add("data dir lock", dirLock.Close)
	if err := cleanDataDir(dirLock); err != nil {
		return fail(err)
	}

	listener, err := net.Listen("tcp", cfg.BitTorrentListenAddr)
	if err != nil {
		return fail(fmt.Errorf("listen on %s: %w", cfg.BitTorrentListenAddr, err))
	}
	// The handshake listener closes this socket too, so this closer tolerates an already-closed listener.
	life.add("bittorrent listener", closeListener(listener))

	buffer, err := newPieceBuffer(cfg.MaxBufferBytes, dataDir)
	if err != nil {
		return fail(fmt.Errorf("create piece buffer: %w", err))
	}
	life.add("piece buffer", buffer.Close)

	// The slots must exist before the client, because the client's CompletedHandshake callback releases them.
	slots, err := newHandshakeSlots(defaultMasterHandshakeSlots, defaultSwarmHandshakeSlots,
		cfg.HandshakeTimeout+handshakeHoldMargin, systemClock{})
	if err != nil {
		return fail(fmt.Errorf("create handshake slots: %w", err))
	}

	// The handshake listener needs the registry, which needs the client, so its closer is registered now and
	// refers to the listener once it exists. It is registered before the client so that it closes after the
	// client and the registry.
	var incoming *knownHashListener
	life.add("handshake listener", func() error {
		if incoming == nil {
			return nil
		}
		return incoming.Close()
	})

	clientCfg := newClientConfig(dataDir, cfg.MasterAllowlist, cfg.ClientDebug, cfg.WireDebug)
	if cfg.disableDHT {
		clientCfg.NoDHT = true
	}
	if err := configureClientListen(clientCfg, cfg.BitTorrentListenAddr); err != nil {
		return fail(fmt.Errorf("configure torrent client listen address: %w", err))
	}
	// The library's handshake deadline matches the inspection deadline, and its pending slot ends before the hold.
	clientCfg.HandshakesTimeout = cfg.HandshakeTimeout
	downloadLimiter, uploadLimiter, err := wireGlobalRateLimits(clientCfg, cfg.GlobalDownloadBytesPerSec, cfg.GlobalUploadBytesPerSec)
	if err != nil {
		return fail(fmt.Errorf("configure global rate limits: %w", err))
	}
	attachHandshakeRelease(clientCfg, slots)
	traffic := newPeerTrafficTracker()
	traffic.install(clientCfg)
	// The tracker's callbacks are installed before the client exists. A callback may wait for queue room, so the
	// tracker is registered after the client: it closes first and wakes those callbacks before the client's Close
	// waits for its connections.
	availability := newAvailabilityTracker()
	availability.install(clientCfg)
	client, err := newRelayClient(clientCfg)
	if err != nil {
		availability.Close()
		traffic.Close()
		return fail(fmt.Errorf("create torrent client: %w", err))
	}
	life.add("torrent client", func() error { return errors.Join(client.Close()...) })
	// Registered after the client so the traffic sampler closes before the client, while connections
	// are still available to its asynchronous close sampler.
	life.add("peer traffic metrics", traffic.Close)
	life.add("master availability", func() error {
		availability.Close()
		return nil
	})

	scheduler := newDemandScheduler(buffer, availability)
	life.add("demand scheduler", scheduler.Close)

	// Registered after the scheduler so it closes before the scheduler: its sessions are dropped while
	// the client is still open.
	registry := newTorrentRegistry(client, buffer, cfg.MaxActiveTorrents)
	registry.setScheduler(scheduler)
	life.add("torrent registry", registry.Close)

	incoming, err = newKnownHashListener(listener, registry, slots, cfg.MasterAllowlist, cfg.HandshakeTimeout)
	if err != nil {
		return fail(fmt.Errorf("create handshake listener: %w", err))
	}

	// The API listener is opened after the registry, so it closes before the registry. The HTTP server
	// closes its listener on shutdown; the listener closer tolerates that.
	apiListener, err := net.Listen("tcp", cfg.ControlAPIListenAddr)
	if err != nil {
		return fail(fmt.Errorf("listen on %s: %w", cfg.ControlAPIListenAddr, err))
	}
	life.add("control api listener", closeListener(apiListener))
	api := newControlServer(registry, cfg.MasterAllowlist)
	life.addHTTPServer("control api", api)
	apiErr := make(chan error, 1)
	go func() {
		if err := api.Serve(apiListener); !errors.Is(err, http.ErrServerClosed) {
			apiErr <- err
		}
	}()

	metrics, err := newRelayMetrics(buffer, scheduler, registry, traffic)
	if err != nil {
		return fail(fmt.Errorf("create metrics: %w", err))
	}
	metricsListener, err := net.Listen("tcp", cfg.MetricsListenAddr)
	if err != nil {
		return fail(fmt.Errorf("listen on %s: %w", cfg.MetricsListenAddr, err))
	}
	life.add("metrics listener", closeListener(metricsListener))
	metricsSrv := newMetricsServer(metrics)
	life.addHTTPServer("metrics", metricsSrv)
	metricsErr := make(chan error, 1)
	go func() {
		if err := metricsSrv.Serve(metricsListener); !errors.Is(err, http.ErrServerClosed) {
			metricsErr <- err
		}
	}()

	client.AddListener(incoming)

	log.Printf("listening on %s; handshakes are accepted from any source only for registered hashes; TCP/uTP connectivity and public-source discovery are enabled; demand-driven piece downloads are gated by connected masters and the bounded buffer",
		listener.Addr())
	log.Printf("plaintext peer handshakes are inspected and replayed into anacrolix; known-hash MSE connections are delegated to it")
	log.Printf("master peers (availability and uploads): %s; all other peers are swarm (no availability, no uploads); disk-backed piece buffer: %d bytes at %s (retained until next startup cleanup); max torrents: %d",
		cfg.masterAllowlistString(), buffer.Stats().CapacityBytes, buffer.path, cfg.MaxActiveTorrents)
	log.Printf("control api listening on %s (PUT /torrents/<hash>); each request supplies its lease",
		apiListener.Addr())
	log.Printf("global peer-data limits, shared by all peer connections: download %d bytes/sec (master and swarm peers), upload %d bytes/sec (piece data sent to masters); tracker and DHT traffic is not limited",
		cfg.GlobalDownloadBytesPerSec, cfg.GlobalUploadBytesPerSec)
	log.Printf("metrics listening on %s (GET /metrics)", metricsListener.Addr())

	return &app{
		cfg:             cfg,
		dataDir:         dataDir,
		client:          client,
		buffer:          buffer,
		registry:        registry,
		listener:        listener,
		incoming:        incoming,
		apiListener:     apiListener,
		apiErr:          apiErr,
		lifecycle:       life,
		metrics:         metrics,
		metricsListener: metricsListener,
		metricsErr:      metricsErr,
		traffic:         traffic,
		availability:    availability,
		scheduler:       scheduler,
		downloadLimiter: downloadLimiter,
		uploadLimiter:   uploadLimiter,
	}, nil
}

// closeListener returns a closer for l that treats an already-closed listener as success.
func closeListener(l net.Listener) func() error {
	return func() error {
		if err := l.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	}
}

// Close releases all resources. It is safe to call more than once.
func (a *app) Close() []error {
	return a.lifecycle.Close()
}

// run starts the app and blocks until ctx is cancelled, then closes all resources. dataRoot is the
// test-only override described on startApp; production passes an empty value and uses cfg.DataDir.
func run(ctx context.Context, cfg Config, dataRoot string) error {
	a, err := startApp(cfg, dataRoot)
	if err != nil {
		return err
	}
	return a.wait(ctx)
}

// wait blocks until ctx is done or the control API fails, then closes the app and returns any failures.
// A control API failure is fatal: the process must not keep running with its API down.
func (a *app) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		log.Printf("shutdown requested; closing resources")
		return errors.Join(a.Close()...)
	case err := <-a.apiErr:
		log.Printf("control api failed: %v; closing resources", err)
		return errors.Join(append([]error{fmt.Errorf("control api: %w", err)}, a.Close()...)...)
	case <-a.incoming.Failed():
		err := a.incoming.FailErr()
		log.Printf("handshake listener failed: %v; closing resources", err)
		return errors.Join(append([]error{fmt.Errorf("handshake listener: %w", err)}, a.Close()...)...)
	case err := <-a.metricsErr:
		log.Printf("metrics server failed: %v; closing resources", err)
		return errors.Join(append([]error{fmt.Errorf("metrics: %w", err)}, a.Close()...)...)
	}
}
