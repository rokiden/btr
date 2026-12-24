package main

import (
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

// Client-backed teardown tests. They use test-only client configs with tracker discovery or TCP
// listening enabled. The production client keeps trackers disabled until PLAN.md Step 8 (see the
// comments at each use). These tests prove what Drop does once those features are on.

// announceRecorder is a local, deterministic HTTP tracker. It answers every announce with an empty peer
// list and a one-hour interval, so the library repeats no announce during a test. It records the event
// of each announce per info hash.
type announceRecorder struct {
	srv    *httptest.Server
	mu     sync.Mutex
	events map[string][]string // info hash hex -> events in arrival order; "" is a regular announce
}

func newAnnounceRecorder(t *testing.T) *announceRecorder {
	t.Helper()
	r := &announceRecorder{events: make(map[string][]string)}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		hash := hex.EncodeToString([]byte(q.Get("info_hash")))
		r.mu.Lock()
		r.events[hash] = append(r.events[hash], q.Get("event"))
		r.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "d8:intervali3600e5:peers0:e")
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *announceRecorder) announceURL() string { return r.srv.URL + "/announce" }

// eventsFor returns a copy of the events recorded for h.
func (r *announceRecorder) eventsFor(h metainfo.Hash) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events[hex.EncodeToString(h[:])]...)
}

// countEvent counts occurrences of event in events.
func countEvent(events []string, event string) int {
	n := 0
	for _, e := range events {
		if e == event {
			n++
		}
	}
	return n
}

// TestExpiryStopsTrackerAnnounces checks that a lease expiry sends the tracker a stopped announce. A
// session's stopped event is sent only after a started announce has succeeded, so the test first waits
// for started. The stopped announce is sent asynchronously by the library's dispatcher, so the test waits
// for it under a bound; the registry-side teardown is synchronous and is checked directly.
func TestExpiryStopsTrackerAnnounces(t *testing.T) {
	tracker := newAnnounceRecorder(t)
	clock := newFakeClock()
	// Test-only config: trackers are enabled. The production config keeps DisableTrackers until Step 8.
	cfg := newClientConfig(t.TempDir(), nil, false, false)
	cfg.DisableTrackers = false
	f := newRegistryFixtureWith(t, cfg, 4, 2, clock)
	h := testInfoHash(0xc1)

	s, _, err := f.registry.Register(h, [][]string{{tracker.announceURL()}}, testLeaseTerm)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	waitFor(t, "started announce", func() bool { return countEvent(tracker.eventsFor(h), "started") == 1 })

	clock.Advance(testLeaseTerm)
	requireTornDown(t, f.registry, h, s)

	waitFor(t, "stopped announce", func() bool { return countEvent(tracker.eventsFor(h), "stopped") == 1 })
	events := tracker.eventsFor(h)
	if events[0] != "started" || events[len(events)-1] != "stopped" {
		t.Fatalf("tracker events = %q; want started first and stopped last", events)
	}
	if countEvent(events, "stopped") != 1 {
		t.Fatalf("tracker events = %q; want exactly one stopped", events)
	}
}

// newLoopbackPeerClient returns a client that dials and listens on loopback only, with trackers, DHT,
// and uTP off, to act as the remote peer in connection tests.
func newLoopbackPeerClient(t *testing.T) *torrent.Client {
	t.Helper()
	return newLoopbackPeerClientWith(t, nil)
}

// newLoopbackPeerClientWith is newLoopbackPeerClient with configure applied to the config before the client
// is created, if configure is not nil.
func newLoopbackPeerClientWith(t *testing.T, configure func(*torrent.ClientConfig)) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableUTP = true
	cfg.DisableWebtorrent = true
	cfg.DisableWebseeds = true
	cfg.DisableIPv6 = true
	cfg.AlwaysWantConns = true
	cfg.ListenHost = func(string) string { return loopbackHost }
	cfg.ListenPort = 0
	if configure != nil {
		configure(cfg)
	}
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("remote client: %v", err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

const loopbackHost = "127.0.0.1"

// TestExpiryClosesPeerConnections checks that a lease expiry closes a live peer connection on the relay
// side. A remote client connects over loopback TCP; after expiry the remote must observe the close.
func TestExpiryClosesPeerConnections(t *testing.T) {
	clock := newFakeClock()
	// Test-only config: TCP listening is on, on loopback only. The production config keeps TCP disabled
	// until Step 8.
	cfg := newClientConfig(t.TempDir(), nil, false, false)
	cfg.DisableTCP = false
	cfg.DisableIPv6 = true
	cfg.ListenHost = func(string) string { return loopbackHost }
	cfg.ListenPort = 0
	f := newRegistryFixtureWith(t, cfg, 4, 2, clock)
	h := testInfoHash(0xc2)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)

	remote := newLoopbackPeerClient(t)
	rt, _ := remote.AddTorrentInfoHash(h)
	relayAddr := &net.TCPAddr{IP: net.ParseIP(loopbackHost), Port: f.client.LocalPort()}
	rt.AddPeers([]torrent.PeerInfo{{Addr: relayAddr, Trusted: true}})

	waitFor(t, "relay to hold the peer connection", func() bool { return len(s.torrent.PeerConns()) == 1 })
	waitFor(t, "remote to hold the connection", func() bool { return len(rt.PeerConns()) == 1 })

	clock.Advance(testLeaseTerm)
	requireTornDown(t, f.registry, h, s)
	waitFor(t, "remote to observe the relay closing the connection", func() bool {
		return len(rt.PeerConns()) == 0
	})
}
