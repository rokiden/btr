package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// freeLoopbackAddr returns a loopback address that was free at the time of the call.
func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		pc, udpErr := net.ListenPacket("udp4", addr)
		ln.Close()
		if udpErr != nil {
			continue
		}
		pc.Close()
		return addr
	}
	t.Fatal("could not reserve a free loopback TCP/UDP port")
	return ""
}

func testConfig(t *testing.T) Config {
	t.Helper()
	cfg := DefaultConfig()
	cfg.disableDHT = true
	cfg.BitTorrentListenAddr = freeLoopbackAddr(t)
	for {
		cfg.ControlAPIListenAddr = freeLoopbackAddr(t)
		cfg.MetricsListenAddr = freeLoopbackAddr(t)
		if cfg.ControlAPIListenAddr != cfg.BitTorrentListenAddr &&
			cfg.MetricsListenAddr != cfg.BitTorrentListenAddr &&
			cfg.MetricsListenAddr != cfg.ControlAPIListenAddr {
			break
		}
	}
	return cfg
}

func TestStartAppCloseReleasesAllResources(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)

	a, err := startApp(cfg, root)
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	if got, want := closerNames(a.lifecycle), []string{"storage dir", "bittorrent listener", "piece buffer", "handshake listener", "torrent client", "peer traffic metrics", "master availability", "demand scheduler", "torrent registry", "control api listener", "control api", "metrics listener", "metrics"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("registered resources = %v, want acquisition order %v", got, want)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 1 {
		t.Fatalf("storage dirs under root = %d (err %v), want 1", len(entries), err)
	}
	dirInfo, err := os.Stat(a.dataDir)
	if err != nil {
		t.Fatalf("stat storage dir: %v", err)
	}
	if got, want := dirInfo.Mode().Perm(), os.FileMode(0o700); got != want {
		t.Fatalf("storage dir mode = %o, want %o", got, want)
	}
	if got := filepath.Dir(a.buffer.path); got != a.dataDir {
		t.Fatalf("piece buffer backing file dir = %s, want %s", got, a.dataDir)
	}
	fileInfo, err := os.Stat(a.buffer.path)
	if err != nil {
		t.Fatalf("stat piece buffer backing file: %v", err)
	}
	if got, want := fileInfo.Size(), cfg.MaxBufferBytes; got != want {
		t.Fatalf("piece buffer backing file size = %d, want %d", got, want)
	}
	if got, want := fileInfo.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("piece buffer backing file mode = %o, want %o", got, want)
	}
	waitForListener(t, cfg.BitTorrentListenAddr)

	// A registered session must be dropped by Close, with its storage handle.
	infoHash := testInfoHash(0xA1)
	if _, _, err := a.registry.Register(infoHash, nil, testLeaseDuration); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if got := a.buffer.Stats().OpenTorrents; got != 1 {
		t.Fatalf("buffer open handles before Close = %d, want 1", got)
	}

	apiAddr := cfg.ControlAPIListenAddr
	metricsAddr := cfg.MetricsListenAddr
	waitForListener(t, apiAddr)
	waitForListener(t, metricsAddr)

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, apiAddr)
	requireNotListening(t, metricsAddr)
	select {
	case <-a.client.Closed():
	default:
		t.Fatal("torrent client is still open after Close")
	}
	if a.registry.Len() != 0 || a.registry.Contains(infoHash) {
		t.Fatal("registry still holds sessions after Close")
	}
	if got := a.buffer.Stats().OpenTorrents; got != 0 {
		t.Fatalf("buffer open handles after Close = %d, want 0", got)
	}
	if _, err := a.buffer.openTorrent(); err == nil {
		t.Fatal("piece buffer accepted a handle after Close")
	}
	if _, err := os.Stat(a.buffer.path); !os.IsNotExist(err) {
		t.Fatalf("piece buffer backing file stat after Close = %v, want not exist", err)
	}
	if !a.buffer.pathRemoved || !a.buffer.fileClosed {
		t.Fatalf("piece buffer Close state pathRemoved=%t fileClosed=%t, want both true", a.buffer.pathRemoved, a.buffer.fileClosed)
	}
	requireEmptyDir(t, root)

	if errs := a.Close(); errs != nil {
		t.Fatalf("second Close() = %v, want nil", errs)
	}
}

func TestStartAppAPIListenFailureReleasesResources(t *testing.T) {
	root := t.TempDir()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	cfg.ControlAPIListenAddr = occupied.Addr().String()
	btAddr := cfg.BitTorrentListenAddr

	if _, err := startApp(cfg, root); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want control API listen failure", err)
	}
	requireEmptyDir(t, root)
	requireNotListening(t, btAddr)
}

func TestStartAppMetricsListenFailureReleasesResources(t *testing.T) {
	root := t.TempDir()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	cfg.MetricsListenAddr = occupied.Addr().String()
	btAddr := cfg.BitTorrentListenAddr
	apiAddr := cfg.ControlAPIListenAddr

	if _, err := startApp(cfg, root); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want metrics listen failure", err)
	}
	requireEmptyDir(t, root)
	requireNotListening(t, btAddr)
	requireNotListening(t, apiAddr)
}

func TestAPIServeFailureStopsApp(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	a, err := startApp(cfg, root)
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	waitForListener(t, cfg.ControlAPIListenAddr)

	// Closing the listener out from under Serve is an unexpected failure, not a shutdown.
	if err := a.apiListener.Close(); err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- a.wait(context.Background()) }()
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "control api") {
			t.Fatalf("wait() = %v, want control API failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return after control API failure")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, cfg.ControlAPIListenAddr)
	requireEmptyDir(t, root)
}

func TestMetricsServeFailureStopsApp(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	a, err := startApp(cfg, root)
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	waitForListener(t, cfg.MetricsListenAddr)

	if err := a.metricsListener.Close(); err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- a.wait(context.Background()) }()
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "metrics") {
			t.Fatalf("wait() = %v, want metrics failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return after metrics failure")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, cfg.ControlAPIListenAddr)
	requireNotListening(t, cfg.MetricsListenAddr)
	requireEmptyDir(t, root)
}

func TestHandshakeListenerFailureStopsApp(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	a, err := startApp(cfg, root)
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	waitForListener(t, cfg.BitTorrentListenAddr)

	// An external raw-listener failure is fatal, but shutdown must not spin in the client's accept loop.
	if err := a.listener.Close(); err != nil {
		t.Fatalf("close raw BitTorrent listener: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- a.wait(context.Background()) }()
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "handshake listener") {
			t.Fatalf("wait() = %v, want handshake listener failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return after handshake listener failure")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, cfg.ControlAPIListenAddr)
	requireEmptyDir(t, root)
}

func TestStartAppRequiresExplicitListenAddresses(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	cfg.BitTorrentListenAddr = ""
	cfg.ControlAPIListenAddr = ""

	if _, err := startApp(cfg, root); err == nil || !strings.Contains(err.Error(), "-listen is required") || !strings.Contains(err.Error(), "-api-listen is required") {
		t.Fatalf("startApp error = %v, want both missing-address errors", err)
	}
	requireEmptyDir(t, root)
}

func TestStartAppInvalidConfigAcquiresNothing(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	cfg.MaxBufferBytes = 0

	if _, err := startApp(cfg, root); err == nil || !strings.Contains(err.Error(), "-max-buffer-bytes") {
		t.Fatalf("startApp error = %v, want -max-buffer-bytes validation error", err)
	}
	requireEmptyDir(t, root)
}

func TestStartAppListenFailureReleasesStorage(t *testing.T) {
	root := t.TempDir()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	cfg.BitTorrentListenAddr = occupied.Addr().String()

	if _, err := startApp(cfg, root); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want listen failure", err)
	}
	requireEmptyDir(t, root)
}

func TestRunClosesResourcesWhenContextCancelled(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- run(ctx, cfg, root) }()

	waitForListener(t, cfg.BitTorrentListenAddr)
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run() = %v, want nil after cancellation", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancellation")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireEmptyDir(t, root)
}

func TestRunRejectsInvalidConfigBeforeStarting(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	cfg.MaxActiveTorrents = 0

	err := run(context.Background(), cfg, root)
	if err == nil || !strings.Contains(err.Error(), "-max-torrents") {
		t.Fatalf("run() = %v, want -max-torrents validation error", err)
	}
	requireEmptyDir(t, root)
}
