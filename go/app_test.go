package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// freeLoopbackAddr returns a loopback address that was free at the time of the call.
func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func testConfig(t *testing.T) Config {
	t.Helper()
	cfg := DefaultConfig()
	cfg.BitTorrentListenAddr = freeLoopbackAddr(t)
	cfg.ControlAPIListenAddr = freeLoopbackAddr(t)
	return cfg
}

func TestStartAppCloseReleasesAllResources(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)

	a, err := startApp(cfg, root)
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	if got, want := closerNames(a.lifecycle), []string{"storage dir", "bittorrent listener", "torrent client"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("registered resources = %v, want acquisition order %v", got, want)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 1 {
		t.Fatalf("storage dirs under root = %d (err %v), want 1", len(entries), err)
	}
	waitForListener(t, cfg.BitTorrentListenAddr)

	// Stand in for a future HTTP listener: register it the way later steps will.
	apiAddr := freeLoopbackAddr(t)
	apiListener, err := net.Listen("tcp", apiAddr)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.NotFoundHandler()}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(apiListener) }()
	a.lifecycle.addHTTPServer("api stand-in", srv)
	waitForListener(t, apiAddr)

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	select {
	case err := <-serveDone:
		if err != http.ErrServerClosed {
			t.Fatalf("HTTP Serve returned %v, want http.ErrServerClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP server was not shut down")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, apiAddr)
	select {
	case <-a.client.Closed():
	default:
		t.Fatal("torrent client is still open after Close")
	}
	requireEmptyDir(t, root)

	if errs := a.Close(); errs != nil {
		t.Fatalf("second Close() = %v, want nil", errs)
	}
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
	cfg.LeaseDuration = 0

	err := run(context.Background(), cfg, root)
	if err == nil || !strings.Contains(err.Error(), "-lease-duration") {
		t.Fatalf("run() = %v, want -lease-duration validation error", err)
	}
	requireEmptyDir(t, root)
}
