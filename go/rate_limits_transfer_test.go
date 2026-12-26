package main

import (
	"fmt"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// secondMasterIP is a second loopback address for a master, so one test can have two masters. It is in
// the test allowlist only where a test adds it.
const secondMasterIP = "127.0.0.4"

// transferTimeout bounds how long a loopback transfer may run. The rate-limited transfers take a few seconds,
// so this only catches a stall.
const transferTimeout = 60 * time.Second

// waitForTransfer polls cond until it holds or transferTimeout passes.
func waitForTransfer(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(transferTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", transferTimeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// requireAggregateCap checks the duration of a transfer of total bytes through one limiter with the given burst
// and rate in bytes per second.
//
// The floor is exact. The limiter starts with at most burst tokens and charges every byte, so the transfer
// cannot finish before (total-burst)/rate. If the peers were charged to separate limiters, each would have
// its own burst and rate, and the transfer would finish well below the floor. The ceiling is a loose
// tolerance for loopback latency and scheduling: a quarter of the floor plus one second.
func requireAggregateCap(t *testing.T, elapsed time.Duration, total, burst, bytesPerSec int64) {
	t.Helper()
	if total <= burst {
		t.Fatalf("test setup: total %d must exceed burst %d for the bound to mean anything", total, burst)
	}
	floor := time.Duration(float64(total-burst) / float64(bytesPerSec) * float64(time.Second))
	ceiling := floor + floor/4 + time.Second
	if elapsed < floor {
		t.Fatalf("transfer of %d bytes took %v, below the aggregate floor %v for a %d bytes/sec cap with %d-byte burst; the cap is not shared or is multiplied",
			total, elapsed, floor, bytesPerSec, burst)
	}
	if elapsed > ceiling {
		t.Fatalf("transfer of %d bytes took %v, above the tolerance %v for a %d bytes/sec cap", total, elapsed, ceiling, bytesPerSec)
	}
	t.Logf("transfer of %d bytes took %v (aggregate floor %v, ceiling %v)", total, elapsed, floor, ceiling)
}

// startRateTestApp starts the app for cfg and closes it at cleanup. It waits for the BitTorrent listener.
func startRateTestApp(t *testing.T, cfg Config) *app {
	t.Helper()
	a, err := startApp(cfg, t.TempDir())
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	t.Cleanup(func() {
		if errs := a.Close(); len(errs) != 0 {
			t.Errorf("Close: %v", errs)
		}
	})
	waitForListener(t, cfg.BitTorrentListenAddr)
	return a
}

// newLeecherAt returns a loopback client that downloads tt from a relay. It dials from localIP, so the relay
// classifies it by that address. It has no listeners, trackers, or DHT, and its connections are plaintext.
func newLeecherAt(t *testing.T, tt *memTorrent, localIP string) *torrent.Torrent {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.DialForPeerConns = false
	cfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{}
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	cl.AddDialer(torrent.NetworkDialer{
		Network: "tcp4",
		Dialer:  &net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(localIP)}},
	})
	mt, _ := cl.AddTorrentInfoHash(tt.hash)
	if err := mt.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("leecher SetInfoBytes: %v", err)
	}
	mt.DownloadAll()
	return mt
}

// relayTCPAddr resolves the configured BitTorrent listen address for AddPeers.
func relayTCPAddr(t *testing.T, addr string) *net.TCPAddr {
	t.Helper()
	ta, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return ta
}

// TestGlobalDownloadLimitIsSharedByMasterAndSwarmPeers has the relay download 3 MiB from two peers at once: a
// master (127.0.0.1) and a swarm peer (127.0.0.2). Both connections read through the one download limiter that
// the app wires in. With a 1 MiB/s cap and a 1 MiB burst, the transfer must take at least 2 s. A per-peer cap
// would let the two peers finish in about 0.5 s.
func TestGlobalDownloadLimitIsSharedByMasterAndSwarmPeers(t *testing.T) {
	const bytesPerSec = 1 << 20
	tt := newMemTorrent(t, 48)
	total := int64(len(tt.data))

	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.GlobalDownloadBytesPerSec = bytesPerSec
	cfg.MaxBufferBytes = 2 * total
	a := startRateTestApp(t, cfg)

	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("relay SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	masterSrc, masterRecv, _ := newSwarmSource(t, tt, testMasterIP)
	swarmSrc, swarmRecv, _ := newSwarmSource(t, tt, testPublicIP)
	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)

	// A connected master that announces no pieces keeps every piece in demand, so the relay
	// downloads from both the master seeder and the swarm seeder.
	requester := dialRawPeer(t, relay, testMasterIP, tt.hash, false)
	requester.awaitHandshake()

	start := time.Now()
	masterSrc.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	swarmSrc.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	waitForTransfer(t, "relay to download every piece", func() bool {
		return s.torrent.BytesCompleted() == total
	})
	elapsed := time.Since(start)

	// Both peers must carry data. A source that received no request had no share of the transfer.
	if masterRecv.count(pp.Request) == 0 || swarmRecv.count(pp.Request) == 0 {
		t.Fatalf("requests from the relay: master source %d, swarm source %d; both must be non-zero",
			masterRecv.count(pp.Request), swarmRecv.count(pp.Request))
	}
	requireAggregateCap(t, elapsed, total, int64(a.downloadLimiter.Burst()), bytesPerSec)
}

// TestGlobalUploadLimitIsSharedByMasterPeers has the relay upload 2 MiB to each of two masters (127.0.0.1 and
// 127.0.0.4). Both uploads share one upload limiter. At 2 MiB/s with the 1 MiB largest-request burst, the 4 MiB
// total must take at least 1.5 s. A per-master cap would let each master finish in about 0.5 s.
func TestGlobalUploadLimitIsSharedByMasterPeers(t *testing.T) {
	const bytesPerSec = 2 << 20
	tt := newMemTorrent(t, 32)
	perMaster := int64(len(tt.data))
	total := 2 * perMaster

	cfg := testConfig(t)
	allow, err := parseCIDRs(testMasterIP + "/32," + secondMasterIP + "/32")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MasterAllowlist = allow
	cfg.GlobalUploadBytesPerSec = bytesPerSec
	cfg.MaxBufferBytes = 2 * perMaster
	a := startRateTestApp(t, cfg)

	// The relay holds every piece before the masters connect, as a finished download would.
	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	for i := 0; i < tt.numPieces(); i++ {
		writePiece(t, s.storage.Impl(), tt, i)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("relay SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	masters := []*torrent.Torrent{
		newLeecherAt(t, tt, testMasterIP),
		newLeecherAt(t, tt, secondMasterIP),
	}
	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)

	start := time.Now()
	for _, m := range masters {
		m.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	}
	waitForTransfer(t, "both masters to download every piece", func() bool {
		for _, m := range masters {
			if m.BytesCompleted() != perMaster {
				return false
			}
		}
		return true
	})
	elapsed := time.Since(start)

	requireAggregateCap(t, elapsed, total, int64(a.uploadLimiter.Burst()), bytesPerSec)
}

// TestTrackerAnnouncesAreNotChargedToPeerDataLimits uses a 1 byte/s cap, so any charge leaves a visible deficit
// in the bucket. Its first phase has a tracker with no peers. The tracker's announce must leave the bucket full.
// Its second phase adds a peer, whose metadata exchange is peer data. That must drain the bucket, which shows that
// the app's download limiter is the one the peer connections use.
func TestTrackerAnnouncesAreNotChargedToPeerDataLimits(t *testing.T) {
	tt := newMemTorrent(t, 2)
	tracker := newLocalTracker(t)

	cfg := testConfig(t)
	cfg.GlobalDownloadBytesPerSec = 1
	cfg.GlobalUploadBytesPerSec = 1
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)

	body := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":300}`, tracker.announceURL())
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, body); status != http.StatusCreated {
		t.Fatalf("control API PUT status = %d, want 201", status)
	}
	waitForTransfer(t, "tracker started announce", func() bool { return tracker.countEvent(tt.hash, "started") == 1 })

	burst := float64(a.downloadLimiter.Burst())
	if got := a.downloadLimiter.Tokens(); got < burst-1 {
		t.Fatalf("tracker announce drained the download limiter: %.1f of %.0f tokens left", got, burst)
	}

	// Positive control: peer metadata exchange is charged to the same limiter.
	_, _, _, sourceAddr := newDiscoverableSource(t, tt, testPublicIP)
	s, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("registered session missing")
	}
	s.torrent.AddPeers([]torrent.PeerInfo{{Addr: sourceAddr, Trusted: true}})
	waitForTransfer(t, "metadata from the peer", func() bool { return s.torrent.Info() != nil })
	if got := a.downloadLimiter.Tokens(); got > burst-1 {
		t.Fatalf("metadata exchange left %.1f of %.0f tokens; peer data was not charged to the app's download limiter", got, burst)
	}
}

// TestDHTTrafficIsNotChargedToPeerDataLimits builds the relay's client with DHT enabled and a loopback bootstrap
// node, so no public bootstrap node is contacted. The client's DHT shares a UDP socket and does not go through
// the peer-connection reader. The download bucket must stay full after the bootstrap node learns about the
// client. The bootstrap node's table size is the positive control that DHT packets were exchanged.
func TestDHTTrafficIsNotChargedToPeerDataLimits(t *testing.T) {
	bootPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	boot, err := dht.NewServer(&dht.ServerConfig{
		Conn:          bootPC,
		NoSecurity:    true,
		StartingNodes: func() ([]dht.Addr, error) { return nil, nil },
	})
	if err != nil {
		bootPC.Close()
		t.Fatal(err)
	}
	t.Cleanup(boot.Close)
	bootAddr := dht.NewAddr(bootPC.LocalAddr())

	cfg := newClientConfig(t.TempDir(), testMasters(t), false, false)
	cfg.NoDHT = false
	cfg.DisableUTP = true
	cfg.DisableTrackers = true
	cfg.ListenPacket = func(network, _ string) (net.PacketConn, error) {
		if network != "udp4" {
			return nil, syscall.EAFNOSUPPORT
		}
		return net.ListenPacket("udp4", "127.0.0.1:0")
	}
	cfg.DhtStartingNodes = func(string) dht.StartingNodesGetter {
		return func() ([]dht.Addr, error) { return []dht.Addr{bootAddr}, nil }
	}
	cfg.ConfigureAnacrolixDhtServer = func(c *dht.ServerConfig) { c.NoSecurity = true }
	down, _, err := wireGlobalRateLimits(cfg, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { cl.Close() })
	if len(cl.DhtServers()) == 0 {
		t.Fatal("client started no DHT server")
	}

	waitForTransfer(t, "DHT exchange with the loopback bootstrap node", func() bool {
		return boot.Stats().Nodes > 0
	})
	burst := float64(down.Burst())
	if got := down.Tokens(); got < burst-1 {
		t.Fatalf("DHT traffic drained the download limiter: %.1f of %.0f tokens left", got, burst)
	}
}
