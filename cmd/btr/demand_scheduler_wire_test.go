package main

import (
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// newSchedulerLeecher returns a loopback master client that downloads tt from the relay and keeps
// its connection after mutual completion.
func newSchedulerLeecher(t *testing.T, tt *memTorrent, localIP string) *torrent.Torrent {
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
	cfg.DropMutuallyCompletePeers = false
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

func TestSchedulerWireDownloadsOnlyMasterMissingPiecesAndReleases(t *testing.T) {
	tt := newMemTorrent(t, 4)
	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)

	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	// The master already has piece 0. Its bitfield is applied before any source is available, so
	// piece 0 must never be requested or buffered by the relay.
	master := dialRawPeer(t, relay, testMasterIP, tt.hash, false)
	master.awaitHandshake()
	master.send(bitfieldMsg(8, 0))
	waitFor(t, "relay to record the master's bitfield", func() bool {
		snap := a.availability.Snapshot(s.torrent)
		return len(snap.Masters) == 1 && snap.MetadataKnown && len(snap.PieceMasters) == 4 && snap.PieceMasters[0] == 1
	})

	source, _, _ := newSwarmSource(t, tt, testPublicIP)
	source.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})

	// Only the three pieces the master lacks are fetched from the swarm source.
	waitFor(t, "relay to fetch exactly the missing pieces", func() bool {
		return s.torrent.BytesCompleted() == 3*testPieceLength &&
			!s.storage.pieceStatus(0).Buffered &&
			s.storage.pieceStatus(1).Complete &&
			s.storage.pieceStatus(2).Complete &&
			s.storage.pieceStatus(3).Complete
	})
	if got := s.storage.pieceStatus(0); got.Buffered {
		t.Fatalf("relay buffered piece 0 that the master already had: %+v", got)
	}

	// The master reports the three delivered pieces; the relay releases every buffered piece.
	for _, msg := range []pp.Message{haveMsg(1), haveMsg(2), haveMsg(3)} {
		master.send(msg)
	}
	waitFor(t, "relay to release all delivered pieces", func() bool {
		stats := a.buffer.Stats()
		return stats.Pieces == 0 && stats.UsedBytes == 0
	})
}

func TestSchedulerWireUploadsToMasterThenReleases(t *testing.T) {
	tt := newMemTorrent(t, 4)
	total := int64(len(tt.data))
	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)

	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	source, _, _ := newSwarmSource(t, tt, testPublicIP)
	source.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	master := newSchedulerLeecher(t, tt, testMasterIP)
	master.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})

	waitForTransfer(t, "master to download every piece from the relay", func() bool {
		return master.BytesCompleted() == total
	})
	waitForTransfer(t, "relay to release every piece after master delivery", func() bool {
		stats := a.buffer.Stats()
		return stats.Pieces == 0 && stats.UsedBytes == 0
	})
}

// TestSchedulerWireNoMasterDoesNotFetch checks that a public source alone creates no demand even
// when metadata is known. A master must connect before the relay requests piece data.
func TestSchedulerWireNoMasterDoesNotFetch(t *testing.T) {
	tt := newMemTorrent(t, 2)
	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)

	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	source, received, _ := newSwarmSource(t, tt, testPublicIP)
	source.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	waitFor(t, "relay connection to public source", func() bool {
		return len(s.torrent.PeerConns()) == 1 && len(source.PeerConns()) == 1
	})
	// Give the scheduler time to reconcile any spurious demand.
	time.Sleep(200 * time.Millisecond)
	if got := s.torrent.BytesCompleted(); got != 0 {
		t.Fatalf("relay completed %d bytes with no master connected", got)
	}
	if stats := a.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("relay buffered data with no master connected: %+v", stats)
	}
	if n := received.count(pp.Request); n != 0 {
		t.Fatalf("relay sent %d piece requests to public source with no master", n)
	}
}
