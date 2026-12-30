package main

import (
	"bytes"
	"crypto/sha1"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

// testLeaseDuration is the lease granted by fixtures that do not configure their own.
const testLeaseDuration = 5 * time.Minute

// testInfoHash returns a valid v1 hash whose bytes are all fill.
func testInfoHash(fill byte) metainfo.Hash {
	var h metainfo.Hash
	for i := range h {
		h[i] = fill
	}
	return h
}

type registryFixture struct {
	registry *torrentRegistry
	buffer   *pieceBuffer
	client   *torrent.Client
}

// newIsolatedClientConfig returns the production client configuration with automatic public
// discovery and network listeners disabled. Unit fixtures use it when they need deterministic
// behaviour without external trackers, DHT bootstrap nodes, or local UDP ports.
func newIsolatedClientConfig(dataDir string, masters []*net.IPNet, clientDebug, wireDebug bool) *torrent.ClientConfig {
	cfg := newClientConfig(dataDir, masters, clientDebug, wireDebug)
	cfg.DisableTrackers = true
	cfg.NoDHT = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableTCP = true
	cfg.DialForPeerConns = false
	cfg.ListenPacket = nil
	cfg.DisableAcceptRateLimiting = true
	return cfg
}

// newRegistryFixture builds a registry over a buffer of the given number of blocks, on the system clock
// and with automatic discovery disabled.
func newRegistryFixture(t *testing.T, blocks, maxTorrents int) *registryFixture {
	t.Helper()
	return newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), blocks, maxTorrents, systemClock{})
}

// newRegistryFixtureWith builds a registry over a client made from cfg and a buffer of the given number
// of blocks. The registry's lease clock is clock.
func newRegistryFixtureWith(t *testing.T, cfg *torrent.ClientConfig, blocks, maxTorrents int, clock leaseClock) *registryFixture {
	t.Helper()
	buffer := newTestPieceBuffer(t, blocks)
	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registry := newTorrentRegistry(client, buffer, maxTorrents)
	registry.clock = clock
	t.Cleanup(func() {
		registry.Close()
		client.Close()
		buffer.Close()
	})
	return &registryFixture{registry: registry, buffer: buffer, client: client}
}

func (f *registryFixture) register(t *testing.T, infoHash metainfo.Hash, trackers [][]string) *torrentSession {
	t.Helper()
	s, _, err := f.registry.Register(infoHash, trackers, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register(%x): %v", infoHash, err)
	}
	return s
}

// announceTiers returns the tracker list the library holds for the session's torrent.
func announceTiers(s *torrentSession) [][]string {
	return s.torrent.Metainfo().AnnounceList
}

func requireTrackers(t *testing.T, s *torrentSession, want [][]string) {
	t.Helper()
	if got := s.Trackers(); !reflect.DeepEqual(got, want) {
		t.Fatalf("session trackers = %v, want %v", got, want)
	}
	if got := announceTiers(s); !reflect.DeepEqual(normalizeTiers(got), normalizeTiers(want)) {
		t.Fatalf("library announce list = %v, want %v", got, want)
	}
}

// normalizeTiers maps empty tier lists to nil so that library and caller lists compare equal.
func normalizeTiers(tiers [][]string) [][]string {
	if len(tiers) == 0 {
		return nil
	}
	return tiers
}

// waitFor polls cond until it holds or the test fails.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestParseV1InfoHash(t *testing.T) {
	valid := "0123456789abcdef0123456789abcdef01234567"
	got, err := parseV1InfoHash(valid)
	if err != nil {
		t.Fatalf("parseV1InfoHash(valid): %v", err)
	}
	upper, err := parseV1InfoHash(strings.ToUpper(valid))
	if err != nil || upper != got {
		t.Fatalf("uppercase hash = %x (err %v), want %x", upper, err, got)
	}

	for name, input := range map[string]string{
		"empty":        "",
		"short":        valid[:39],
		"long":         valid + "0",
		"v2 length":    strings.Repeat("ab", 32),
		"non-hex":      strings.Repeat("zz", 20),
		"all zero":     strings.Repeat("00", 20),
		"with prefix":  "0x" + valid[:38],
		"with padding": " " + valid[:39],
	} {
		if _, err := parseV1InfoHash(input); err == nil {
			t.Errorf("%s: parseV1InfoHash(%q) accepted invalid hash", name, input)
		}
	}
}

func TestValidateTrackers(t *testing.T) {
	valid := [][]string{{"https://tracker.example/announce", "udp://tracker.example:6969"}, {"http://backup.example/a"}}
	if err := validateTrackers(valid); err != nil {
		t.Fatalf("validateTrackers(valid): %v", err)
	}
	if err := validateTrackers(nil); err != nil {
		t.Fatalf("validateTrackers(nil): %v", err)
	}
	for _, bad := range []string{"", "ftp://tracker.example/x", "tracker.example:80", "https://", "http://[::1", "https://user:pass@tracker.example/announce"} {
		if err := validateTrackers([][]string{{bad}}); err == nil {
			t.Errorf("validateTrackers accepted %q", bad)
		} else if strings.Contains(bad, "user:pass") && strings.Contains(err.Error(), "pass") {
			t.Errorf("userinfo validation error exposes credentials: %v", err)
		}
	}
}

func TestRegisterCreatesMetadataLessSession(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	infoHash := testInfoHash(0x41)
	trackers := [][]string{{"https://tracker.example/announce"}, {"udp://backup.example:6969"}}

	s, reg, err := f.registry.Register(infoHash, trackers, testLeaseDuration)
	if err != nil || !reg.created {
		t.Fatalf("Register = created %t, err %v; want created", reg.created, err)
	}
	if s.torrent.InfoHash() != infoHash {
		t.Fatalf("torrent hash = %x, want %x", s.torrent.InfoHash(), infoHash)
	}
	if s.torrent.Info() != nil {
		t.Fatal("new session has metadata, want metadata-less")
	}
	if tor, ok := f.client.Torrent(infoHash); !ok || tor != s.torrent {
		t.Fatal("client does not hold the session's torrent")
	}
	if got, ok := f.registry.Lookup(infoHash); !ok || got != s {
		t.Fatal("Lookup did not return the session")
	}
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d, want 1", f.registry.Len())
	}
	if stats := f.buffer.Stats(); stats.OpenTorrents != 1 {
		t.Fatalf("buffer open handles = %d, want 1", stats.OpenTorrents)
	}
	requireTrackers(t, s, trackers)
}

func TestRegisterRejectsInvalidTrackersWithoutSession(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	infoHash := testInfoHash(0x42)

	if _, _, err := f.registry.Register(infoHash, [][]string{{"ftp://tracker.example/x"}}, testLeaseDuration); err == nil {
		t.Fatal("Register accepted an unsupported tracker scheme")
	}
	if f.registry.Contains(infoHash) || f.registry.Len() != 0 {
		t.Fatal("invalid registration left a session behind")
	}
	if stats := f.buffer.Stats(); stats.OpenTorrents != 0 {
		t.Fatalf("invalid registration opened %d buffer handles", stats.OpenTorrents)
	}
}

func TestRegisterRejectsZeroHashBeforeAcquiringResources(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)

	var (
		err      error
		panicked any
	)
	func() {
		defer func() { panicked = recover() }()
		_, _, err = f.registry.Register(metainfo.Hash{}, [][]string{{"https://tracker.example/announce"}}, testLeaseDuration)
	}()
	if panicked != nil {
		t.Fatalf("Register(zero hash) panicked: %v", panicked)
	}
	if err == nil {
		t.Fatal("Register(zero hash) succeeded, want error")
	}
	if f.registry.Len() != 0 {
		t.Fatalf("Len = %d after zero-hash Register, want 0", f.registry.Len())
	}
	if _, ok := f.client.Torrent(metainfo.Hash{}); ok {
		t.Fatal("zero-hash Register created a client torrent")
	}
	if got := f.buffer.Stats(); got.OpenTorrents != 0 || got.UsedBytes != 0 || got.Pieces != 0 {
		t.Fatalf("zero-hash Register left buffer state %+v, want no handles or bytes", got)
	}
}

func TestRepeatedRegisterIsIdempotentAndReplacesTrackers(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	infoHash := testInfoHash(0x51)
	first := f.register(t, infoHash, [][]string{{"https://old.example/announce"}})

	// Admit a piece through the session's handle so that a session reset would be visible.
	payload := pattern(testBlock, 7)
	if _, err := testPiece(first.storage, 0, testBlock).WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	before := f.buffer.Stats()

	second, reg, err := f.registry.Register(infoHash, [][]string{{"https://new.example/announce"}, {"udp://new.example:6969"}}, testLeaseDuration)
	if err != nil {
		t.Fatalf("repeated Register: %v", err)
	}
	if reg.created {
		t.Fatal("repeated Register reported created")
	}
	if second != first || second.torrent != first.torrent || second.storage != first.storage {
		t.Fatal("repeated Register replaced the session, torrent, or storage handle")
	}
	if got := f.buffer.Stats(); got != before {
		t.Fatalf("buffer stats changed on repeated Register: %+v -> %+v", before, got)
	}
	got := make([]byte, testBlock)
	if _, err := testPiece(first.storage, 0, testBlock).ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("piece data changed on repeated Register")
	}

	requireTrackers(t, second, [][]string{{"https://new.example/announce"}, {"udp://new.example:6969"}})

	// An identical repeat changes nothing; an empty list removes every tracker.
	if _, reg, err := f.registry.Register(infoHash, [][]string{{"https://new.example/announce"}, {"udp://new.example:6969"}}, testLeaseDuration); err != nil || reg.created {
		t.Fatalf("identical repeat = created %t, err %v", reg.created, err)
	}
	if _, _, err := f.registry.Register(infoHash, nil, testLeaseDuration); err != nil {
		t.Fatalf("clearing trackers: %v", err)
	}
	requireTrackers(t, second, nil)
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d after repeats, want 1", f.registry.Len())
	}
}

func TestMaxActiveTorrentsLimit(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	a := testInfoHash(0x61)
	b := testInfoHash(0x62)
	c := testInfoHash(0x63)
	f.register(t, a, nil)
	f.register(t, b, nil)

	if _, _, err := f.registry.Register(c, nil, testLeaseDuration); !errors.Is(err, errTooManyTorrents) {
		t.Fatalf("third Register error = %v, want errTooManyTorrents", err)
	}
	if f.registry.Contains(c) {
		t.Fatal("rejected registration left a session behind")
	}
	if _, ok := f.client.Torrent(c); ok {
		t.Fatal("rejected registration created a client torrent")
	}

	// Updating an existing session is not a new active torrent, so it works at the limit.
	if _, reg, err := f.registry.Register(a, [][]string{{"https://tracker.example/announce"}}, testLeaseDuration); err != nil || reg.created {
		t.Fatalf("update at limit = created %t, err %v", reg.created, err)
	}

	if !f.registry.Drop(b) {
		t.Fatal("Drop(b) reported no session")
	}
	f.register(t, c, nil)
	if f.registry.Len() != 2 {
		t.Fatalf("Len = %d after drop and register, want 2", f.registry.Len())
	}
}

func TestDropRemovesSessionAndFreesUnpinnedStorage(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	infoHash := testInfoHash(0x71)
	s := f.register(t, infoHash, nil)

	unpinned := testPiece(s.storage, 0, testBlock)
	if _, err := unpinned.WriteAt(pattern(testBlock, 1), 0); err != nil {
		t.Fatal(err)
	}
	pinned := testPiece(s.storage, 1, testBlock)
	if _, err := pinned.WriteAt(pattern(testBlock, 2), 0); err != nil {
		t.Fatal(err)
	}
	reader, err := pinned.NewReader()
	if err != nil {
		t.Fatal(err)
	}

	if !f.registry.Drop(infoHash) {
		t.Fatal("Drop reported no session")
	}
	if f.registry.Contains(infoHash) {
		t.Fatal("dropped session is still registered")
	}
	if _, ok := f.client.Torrent(infoHash); ok {
		t.Fatal("dropped session's torrent is still in the client")
	}
	stats := f.buffer.Stats()
	if stats.OpenTorrents != 0 || stats.Pieces != 1 || stats.UsedBytes != testBlock || stats.PinnedBytes != testBlock {
		t.Fatalf("after drop stats = %+v; want only the pinned piece left", stats)
	}

	// The pinned reader still sees its data until it closes, then the piece is freed.
	got := make([]byte, testBlock)
	if _, err := reader.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatalf("pinned read after drop: %v", err)
	}
	if !bytes.Equal(got, pattern(testBlock, 2)) {
		t.Fatal("pinned piece data changed after drop")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if got := f.buffer.Stats(); got.UsedBytes != 0 || got.Pieces != 0 || got.FreeBytes != got.CapacityBytes {
		t.Fatalf("after reader close stats = %+v; want empty pool", got)
	}

	if f.registry.Drop(infoHash) {
		t.Fatal("second Drop reported a session")
	}
}

func TestRegistryCloseDropsSessionsAndRejectsRegistration(t *testing.T) {
	f := newRegistryFixture(t, 4, 2)
	s := f.register(t, testInfoHash(0x81), nil)
	if _, err := testPiece(s.storage, 0, testBlock).WriteAt(pattern(testBlock, 3), 0); err != nil {
		t.Fatal(err)
	}

	if err := f.registry.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.registry.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if f.registry.Len() != 0 {
		t.Fatalf("Len = %d after Close, want 0", f.registry.Len())
	}
	if got := f.buffer.Stats(); got.OpenTorrents != 0 || got.UsedBytes != 0 {
		t.Fatalf("stats after Close = %+v; want no handles or pieces", got)
	}
	if _, _, err := f.registry.Register(testInfoHash(0x82), nil, testLeaseDuration); !errors.Is(err, errRegistryClosed) {
		t.Fatalf("Register after Close error = %v, want errRegistryClosed", err)
	}
}

func TestPieceLengthLimitIsEnforcedOnceMetadataIsKnown(t *testing.T) {
	// The pool holds one block, so any piece longer than one block cannot be stored.
	info := metainfo.Info{
		Name:        "oversized",
		PieceLength: 2 * testBlock,
		Length:      2 * testBlock,
		Pieces:      make([]byte, sha1.Size),
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	infoHash := metainfo.Hash(sha1.Sum(infoBytes))

	f := newRegistryFixture(t, 1, 2)
	s := f.register(t, infoHash, nil)
	if s.torrent.Info() != nil {
		t.Fatal("session has metadata before SetInfoBytes")
	}
	if err := s.torrent.SetInfoBytes(infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	waitFor(t, "oversized session to be dropped", func() bool { return !f.registry.Contains(infoHash) })
	if _, ok := f.client.Torrent(infoHash); ok {
		t.Fatal("oversized torrent remains in the client")
	}
	if got := f.buffer.Stats(); got.OpenTorrents != 0 {
		t.Fatalf("oversized session left %d buffer handles", got.OpenTorrents)
	}
}

func TestPieceLengthWithinPoolKeepsSession(t *testing.T) {
	info := metainfo.Info{
		Name:        "fits",
		PieceLength: testBlock,
		Length:      testBlock,
		Pieces:      make([]byte, sha1.Size),
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	infoHash := metainfo.Hash(sha1.Sum(infoBytes))

	f := newRegistryFixture(t, 1, 2)
	s := f.register(t, infoHash, nil)
	if err := s.torrent.SetInfoBytes(infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()
	if f.registry.enforcePieceLength(s) {
		t.Fatal("piece length equal to pool capacity was rejected")
	}
	if !f.registry.Contains(infoHash) {
		t.Fatal("session with fitting piece length was dropped")
	}
}

func TestMetadataLessSessionIsDroppedByRegistryClose(t *testing.T) {
	f := newRegistryFixture(t, 1, 2)
	s := f.register(t, testInfoHash(0x91), nil)
	if err := f.registry.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.torrent.Closed():
	case <-time.After(5 * time.Second):
		t.Fatal("metadata-less torrent stayed open after registry Close")
	}
}

// TestRegisterGrantsAndRenewsLeaseFromRequest checks that each call's lease is measured from now with
// the requested duration, that a renewal may change the duration, and that a non-positive lease is
// rejected before any session is created.
func TestRegisterGrantsAndRenewsLeaseFromRequest(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0x95)
	now := clock.Now()

	s, reg, err := f.registry.Register(h, nil, time.Minute)
	if err != nil || !reg.created || reg.lease != time.Minute || !reg.leaseExpires.Equal(now.Add(time.Minute)) {
		t.Fatalf("create = %+v, err %v; want lease 1m expiring at %s", reg, err, now.Add(time.Minute))
	}

	clock.Advance(30 * time.Second)
	now = clock.Now()
	trackers := [][]string{{"https://renew.example/announce"}}
	again, reg, err := f.registry.Register(h, trackers, 2*time.Hour)
	if err != nil || reg.created || again != s {
		t.Fatalf("renew = created %t, err %v, same session %t", reg.created, err, again == s)
	}
	if reg.lease != 2*time.Hour || !reg.leaseExpires.Equal(now.Add(2*time.Hour)) {
		t.Fatalf("renewed registration = %+v, want lease 2h expiring at %s", reg, now.Add(2*time.Hour))
	}
	if !reflect.DeepEqual(reg.trackers, trackers) {
		t.Fatalf("registration trackers = %v, want %v", reg.trackers, trackers)
	}
	if got := sessionLease(s); !got.Equal(now.Add(2 * time.Hour)) {
		t.Fatalf("session deadline = %s, want %s", got, now.Add(2*time.Hour))
	}

	for _, lease := range []time.Duration{0, -time.Second} {
		if _, _, err := f.registry.Register(testInfoHash(0x96), nil, lease); err == nil {
			t.Fatalf("Register with lease %s succeeded, want error", lease)
		}
	}
	if f.registry.Contains(testInfoHash(0x96)) || f.registry.Len() != 1 {
		t.Fatalf("rejected lease left sessions: Len = %d", f.registry.Len())
	}
}
