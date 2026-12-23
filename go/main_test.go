package main

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

func TestIncomingHandshakeRegistersHashAndReplaysSocket(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.AcceptPeerConnections = true
	cfg.AlwaysWantConns = true
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DialForPeerConns = false
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	client, err := torrent.NewClient(cfg)
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}

	allowed, err := parseCIDRs("127.0.0.0/8")
	if err != nil {
		client.Close()
		listener.Close()
		t.Fatal(err)
	}
	incoming := &registeringListener{
		Listener:     listener,
		client:       client,
		allowedPeers: allowed,
		maxTorrents:  1,
		handshakeTTL: time.Second,
		known:        make(map[metainfo.Hash]struct{}),
	}
	client.AddListener(incoming)
	t.Cleanup(func() {
		client.Close()
		incoming.Close()
	})

	peer, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}

	want := make([]byte, handshakeLen)
	want[0] = byte(protocolLen)
	copy(want[1:], protocolName)
	for i := infoHashStart; i < infoHashEnd; i++ {
		want[i] = byte(i)
	}
	for i := peerIDStart; i < peerIDEnd; i++ {
		want[i] = byte(i)
	}
	if _, err := peer.Write(want); err != nil {
		t.Fatal(err)
	}

	got := make([]byte, handshakeLen)
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatalf("read response handshake: %v", err)
	}
	if got[0] != byte(protocolLen) || string(got[1:1+protocolLen]) != protocolName {
		t.Fatalf("response is not a BitTorrent handshake: %x", got)
	}
	if !bytes.Equal(got[infoHashStart:infoHashEnd], want[infoHashStart:infoHashEnd]) {
		t.Fatalf("response info hash = %x, want %x", got[infoHashStart:infoHashEnd], want[infoHashStart:infoHashEnd])
	}

	var infoHash metainfo.Hash
	copy(infoHash[:], want[infoHashStart:infoHashEnd])
	if _, ok := client.Torrent(infoHash); !ok {
		t.Fatalf("torrent hash %x was not registered", infoHash)
	}
}

func TestSummarizeBitfield(t *testing.T) {
	summary := summarizeBitfield([]bool{true, true, false, true, false, false, true, false, true})
	if summary.pieces != 9 || summary.have != 5 {
		t.Fatalf("piece counts = %d total, %d have; want 9 total, 5 have", summary.pieces, summary.have)
	}
	if summary.bitmapHex != "d280" {
		t.Fatalf("bitmap hex = %q, want d280", summary.bitmapHex)
	}
	if summary.haveRanges != "0-1,3,6,8" {
		t.Fatalf("have ranges = %q, want 0-1,3,6,8", summary.haveRanges)
	}
	if summary.missingRanges != "2,4-5,7" {
		t.Fatalf("missing ranges = %q, want 2,4-5,7", summary.missingRanges)
	}
}

func TestParseCIDRs(t *testing.T) {
	networks, err := parseCIDRs("127.0.0.1/32, ::1/128")
	if err != nil {
		t.Fatal(err)
	}
	if len(networks) != 2 {
		t.Fatalf("got %d networks, want 2", len(networks))
	}
	if _, err := parseCIDRs("not-a-cidr"); err == nil {
		t.Fatal("parseCIDRs accepted an invalid CIDR")
	}
}
