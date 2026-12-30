package main

import (
	"bytes"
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
	cfg.disableAcceptRateLimiting = true
	cfg.DataDir = t.TempDir()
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

func requireDataDir(t *testing.T, dir string) {
	t.Helper()
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("data directory %s was removed: %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("data directory %s is not a directory", dir)
	}
}

func requireCacheBin(t *testing.T, dir string, wantSize int64) {
	t.Helper()
	requireDataDir(t, dir)
	path := filepath.Join(dir, pieceBufferFileName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("cache.bin %s missing: %v", path, err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("%s is not a regular file", path)
	}
	if wantSize >= 0 && info.Size() != wantSize {
		t.Fatalf("cache.bin size = %d, want %d", info.Size(), wantSize)
	}
}

func requireDataDirHasNoSubdirs(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("data directory %s has app-created subdirectory %s", dir, entry.Name())
		}
	}
}

func requireCompletionDBInDataDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), ".torrent.") {
			return
		}
	}
	t.Fatalf("library completion DB and sidecars are not directly in data directory %s: %v", dir, entries)
}

func TestStartAppCloseReleasesAllResources(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir

	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	if got, want := closerNames(a.lifecycle), []string{"data dir lock", "bittorrent listener", "piece buffer", "admission listener", "torrent client", "peer traffic metrics", "master availability", "demand scheduler", "torrent registry", "control api listener", "control api", "metrics listener", "metrics"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("registered resources = %v, want acquisition order %v", got, want)
	}
	if got, want := a.dataDir, root; got != want {
		t.Fatalf("app dataDir = %s, want supplied %s", got, want)
	}
	requireDataDir(t, root)
	requireDataDirHasNoSubdirs(t, root)
	if got, want := a.buffer.path, filepath.Join(root, "cache.bin"); got != want {
		t.Fatalf("piece buffer backing file path = %s, want exact %s", got, want)
	}
	if got := filepath.Base(a.buffer.path); got != "cache.bin" {
		t.Fatalf("piece buffer backing file name = %q, want cache.bin", got)
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	fileInfo, err := os.Stat(a.buffer.path)
	if err != nil {
		t.Fatalf("stat piece buffer backing file: %v", err)
	}
	if got, want := fileInfo.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("piece buffer backing file mode = %o, want %o", got, want)
	}
	requireCompletionDBInDataDir(t, root)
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
	if !a.buffer.fileClosed {
		t.Fatal("piece buffer Close did not close cache.bin descriptor")
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	requireDataDirHasNoSubdirs(t, root)
	requireCompletionDBInDataDir(t, root)

	if errs := a.Close(); errs != nil {
		t.Fatalf("second Close() = %v, want nil", errs)
	}
}

func TestStartAppAPIListenFailureReleasesResources(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	root := cfg.DataDir
	cfg.ControlAPIListenAddr = occupied.Addr().String()
	btAddr := cfg.BitTorrentListenAddr

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want control API listen failure", err)
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	requireNotListening(t, btAddr)
}

func TestStartAppMetricsListenFailureReleasesResources(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	root := cfg.DataDir
	cfg.MetricsListenAddr = occupied.Addr().String()
	btAddr := cfg.BitTorrentListenAddr
	apiAddr := cfg.ControlAPIListenAddr

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want metrics listen failure", err)
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	requireNotListening(t, btAddr)
	requireNotListening(t, apiAddr)
}

func TestAPIServeFailureStopsApp(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	a, err := startApp(cfg, "")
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
	requireCacheBin(t, root, cfg.MaxBufferBytes)
}

func TestMetricsServeFailureStopsApp(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	a, err := startApp(cfg, "")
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
	requireCacheBin(t, root, cfg.MaxBufferBytes)
}

func TestHandshakeListenerFailureStopsApp(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	a, err := startApp(cfg, "")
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
		if err == nil || !strings.Contains(err.Error(), "admission listener") {
			t.Fatalf("wait() = %v, want admission listener failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return after admission listener failure")
	}
	requireNotListening(t, cfg.BitTorrentListenAddr)
	requireNotListening(t, cfg.ControlAPIListenAddr)
	requireCacheBin(t, root, cfg.MaxBufferBytes)
}

func TestStartAppRequiresExplicitListenAddresses(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	cfg.BitTorrentListenAddr = ""
	cfg.ControlAPIListenAddr = ""

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "-listen is required") || !strings.Contains(err.Error(), "-api-listen is required") {
		t.Fatalf("startApp error = %v, want both missing-address errors", err)
	}
	requireEmptyDir(t, root)
}

func TestStartAppInvalidConfigAcquiresNothing(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	cfg.MaxBufferBytes = 0

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "-max-buffer-bytes") {
		t.Fatalf("startApp error = %v, want -max-buffer-bytes validation error", err)
	}
	requireEmptyDir(t, root)
}

func TestStartAppListenFailureReleasesStorage(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := testConfig(t)
	root := cfg.DataDir
	if err := os.WriteFile(filepath.Join(root, "stale"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.BitTorrentListenAddr = occupied.Addr().String()

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "listen on") {
		t.Fatalf("startApp error = %v, want listen failure", err)
	}
	requireEmptyDir(t, root)
}

func TestStartAppRejectsMissingDataDir(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	cfg.DataDir = ""

	_, err := startApp(cfg, "")
	if err == nil || !strings.Contains(err.Error(), "-data-dir is required") {
		t.Fatalf("startApp error = %v, want -data-dir validation error", err)
	}
	requireEmptyDir(t, root)

	// The test-only dataRoot override must not bypass required configuration validation.
	overrideRoot := t.TempDir()
	if _, err := startApp(cfg, overrideRoot); err == nil || !strings.Contains(err.Error(), "-data-dir is required") {
		t.Fatalf("startApp with override error = %v, want -data-dir validation error", err)
	}
	requireEmptyDir(t, overrideRoot)
}

func TestStartAppRequiresExistingDataDir(t *testing.T) {
	cfg := testConfig(t)
	missing := filepath.Join(t.TempDir(), "missing")
	cfg.DataDir = missing

	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "data directory") {
		t.Fatalf("startApp error = %v, want missing data directory error", err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("startApp created missing data directory %s: %v", missing, err)
	}

	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = notDir
	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("startApp error = %v, want not-a-directory error", err)
	}
	data, err := os.ReadFile(notDir)
	if err != nil || string(data) != "keep" {
		t.Fatalf("non-directory data path changed: data=%q err=%v", data, err)
	}
}

func TestStartAppCleansExistingDataDirAtStartAndRetainsFilesOnClose(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir

	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "stale.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".hidden"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, pieceBufferFileName), []byte("stale cache"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "nested", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "nested", "deep", "old.bin"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}

	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	for _, name := range []string{"stale.txt", ".hidden", "nested", "link"} {
		if _, err := os.Lstat(filepath.Join(root, name)); !os.IsNotExist(err) {
			t.Fatalf("startup cleanup left %s in data directory: %v", name, err)
		}
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "keep" {
		t.Fatalf("startup cleanup followed symlink and changed target: data=%q err=%v", data, err)
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	requireDataDirHasNoSubdirs(t, root)

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	requireCacheBin(t, root, cfg.MaxBufferBytes)
	requireDataDirHasNoSubdirs(t, root)
	for _, name := range []string{"stale.txt", ".hidden", "nested", "link"} {
		if _, err := os.Lstat(filepath.Join(root, name)); !os.IsNotExist(err) {
			t.Fatalf("shutdown recreated or retained cleaned entry %s: %v", name, err)
		}
	}
}

func TestStartAppResolvesRelativeDataDir(t *testing.T) {
	target := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(cwd, target)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.DataDir = rel

	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a.dataDir, absTarget; got != want {
		t.Fatalf("app dataDir = %s, want resolved absolute %s", got, want)
	}
	if !filepath.IsAbs(a.dataDir) {
		t.Fatalf("app dataDir = %s, want absolute path", a.dataDir)
	}
	if got, want := a.buffer.path, filepath.Join(absTarget, "cache.bin"); got != want {
		t.Fatalf("backing file path = %s, want %s", got, want)
	}
	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	requireCacheBin(t, absTarget, cfg.MaxBufferBytes)
}

func TestStartAppSecondInstanceCannotLockDataDir(t *testing.T) {
	cfg := testConfig(t)
	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("first startApp: %v", err)
	}
	waitForListener(t, cfg.BitTorrentListenAddr)

	marker := filepath.Join(cfg.DataDir, "in-use-marker")
	if err := os.WriteFile(marker, []byte("first instance"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := startApp(cfg, ""); err == nil || !strings.Contains(strings.ToLower(err.Error()), "lock") {
		t.Fatalf("second startApp error = %v, want data directory lock failure", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("second instance cleaned data directory before failing lock: %v", err)
	}
	requireCacheBin(t, cfg.DataDir, cfg.MaxBufferBytes)

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("first Close() = %v, want no errors", errs)
	}

	a2, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp after first Close: %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("later instance did not clean prior data directory contents: %v", err)
	}
	if errs := a2.Close(); len(errs) != 0 {
		t.Fatalf("second Close() = %v, want no errors", errs)
	}
	requireCacheBin(t, cfg.DataDir, cfg.MaxBufferBytes)
}

func TestRunClosesResourcesWhenContextCancelled(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- run(ctx, cfg, "") }()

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
	requireCacheBin(t, root, cfg.MaxBufferBytes)
}

func TestRunRejectsInvalidConfigBeforeStarting(t *testing.T) {
	cfg := testConfig(t)
	root := cfg.DataDir
	marker := filepath.Join(root, "keep")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.MaxActiveTorrents = 0

	err := run(context.Background(), cfg, "")
	if err == nil || !strings.Contains(err.Error(), "-max-torrents") {
		t.Fatalf("run() = %v, want -max-torrents validation error", err)
	}
	data, err := os.ReadFile(marker)
	if err != nil || !bytes.Equal(data, []byte("keep")) {
		t.Fatalf("invalid configuration cleaned data directory: data=%q err=%v", data, err)
	}
}
