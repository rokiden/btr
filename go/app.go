package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"

	"github.com/anacrolix/torrent"
)

// app owns the process resources. Its lifecycle closes them in reverse acquisition order: registered
// HTTP servers, the torrent registry (dropping every session), the torrent client, the piece buffer,
// the BitTorrent listener, and then the storage directory. The client does not close listeners passed
// to AddListener, so the listener is closed explicitly.
type app struct {
	cfg       Config
	dataDir   string
	client    *torrent.Client
	buffer    *pieceBuffer
	registry  *torrentRegistry
	listener  net.Listener
	incoming  *knownHashListener
	lifecycle *lifecycle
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

	// Registered last so it closes first: its sessions are dropped while the client is still open.
	registry := newTorrentRegistry(client, buffer, cfg.MaxActiveTorrents)
	life.add("torrent registry", registry.Close)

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
	log.Printf("configured but not yet active: control-api=%s metrics=%s lease=%s global-download-bytes-per-sec=%d global-upload-bytes-per-sec=%d",
		cfg.ControlAPIListenAddr, cfg.MetricsListenAddr, cfg.LeaseDuration,
		cfg.GlobalDownloadBytesPerSec, cfg.GlobalUploadBytesPerSec)

	return &app{
		cfg:       cfg,
		dataDir:   dataDir,
		client:    client,
		buffer:    buffer,
		registry:  registry,
		listener:  listener,
		incoming:  incoming,
		lifecycle: life,
	}, nil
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

// wait blocks until ctx is done and then closes the app, returning any shutdown failures.
func (a *app) wait(ctx context.Context) error {
	<-ctx.Done()
	log.Printf("shutdown requested; closing resources")
	return errors.Join(a.Close()...)
}
