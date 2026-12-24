package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"

	"github.com/anacrolix/torrent"
)

// app owns the process resources. Its lifecycle closes them in reverse acquisition order: the control
// API server and its listener, the torrent registry (dropping every session), the torrent client, the
// piece buffer, the BitTorrent listener, and then the storage directory. The client does not close
// listeners passed to AddListener, so the listener is closed explicitly.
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
}

// startApp validates cfg and acquires resources. dataRoot is the parent of the temporary storage
// directory; an empty value uses the OS temporary directory. On failure, every resource acquired so
// far is released before the error is returned.
func startApp(cfg Config, dataRoot string) (*app, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	life := &lifecycle{}
	fail := func(err error) (*app, error) {
		return nil, errors.Join(append([]error{err}, life.Close()...)...)
	}

	dataDir, err := os.MkdirTemp(dataRoot, "btr-go-peer-")
	if err != nil {
		return fail(fmt.Errorf("create storage dir: %w", err))
	}
	life.add("storage dir", func() error { return os.RemoveAll(dataDir) })

	listener, err := net.Listen("tcp", cfg.BitTorrentListenAddr)
	if err != nil {
		return fail(fmt.Errorf("listen on %s: %w", cfg.BitTorrentListenAddr, err))
	}
	life.add("bittorrent listener", listener.Close)

	buffer, err := newPieceBuffer(cfg.MaxBufferBytes)
	if err != nil {
		return fail(fmt.Errorf("create piece buffer: %w", err))
	}
	life.add("piece buffer", buffer.Close)

	client, err := torrent.NewClient(newClientConfig(dataDir, cfg.ClientDebug, cfg.WireDebug))
	if err != nil {
		return fail(fmt.Errorf("create torrent client: %w", err))
	}
	life.add("torrent client", func() error { return errors.Join(client.Close()...) })

	// Registered after the client so it closes before the client: its sessions are dropped while the
	// client is still open.
	registry := newTorrentRegistry(client, buffer, cfg.MaxActiveTorrents)
	life.add("torrent registry", registry.Close)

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

	incoming := &knownHashListener{
		Listener:     listener,
		registry:     registry,
		allowedPeers: cfg.MasterAllowlist,
		handshakeTTL: cfg.HandshakeTimeout,
	}
	client.AddListener(incoming)

	log.Printf("listening on %s; handshakes are accepted only for registered hashes; piece upload/download and discovery are disabled",
		listener.Addr())
	log.Printf("plaintext peer handshakes are inspected and replayed into anacrolix; known-hash MSE connections are delegated to it")
	log.Printf("allowed peers: %s; piece buffer: %d bytes; max torrents: %d",
		cfg.masterAllowlistString(), buffer.Stats().CapacityBytes, cfg.MaxActiveTorrents)
	log.Printf("control api listening on %s (PUT /torrents/<hash>); each request supplies its lease",
		apiListener.Addr())
	log.Printf("configured but not yet active: metrics=%s global-download-bytes-per-sec=%d global-upload-bytes-per-sec=%d",
		cfg.MetricsListenAddr, cfg.GlobalDownloadBytesPerSec, cfg.GlobalUploadBytesPerSec)

	return &app{
		cfg:         cfg,
		dataDir:     dataDir,
		client:      client,
		buffer:      buffer,
		registry:    registry,
		listener:    listener,
		incoming:    incoming,
		apiListener: apiListener,
		apiErr:      apiErr,
		lifecycle:   life,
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

// run starts the app and blocks until ctx is cancelled, then closes all resources.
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
	}
}
