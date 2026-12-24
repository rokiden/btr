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

// handshakeFixture runs the production client configuration behind knownHashListener, with a
// registry that is the only creator of torrents.
type handshakeFixture struct {
	addr     string
	client   *torrent.Client
	registry *torrentRegistry
}

func newHandshakeFixture(t *testing.T) *handshakeFixture {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	buffer := newTestPieceBuffer(t, 16)
	client, err := torrent.NewClient(newClientConfig(t.TempDir(), false, false))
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
	registry := newTorrentRegistry(client, buffer, 4)
	incoming := &knownHashListener{
		Listener:     listener,
		registry:     registry,
		allowedPeers: allowed,
		handshakeTTL: time.Second,
	}
	client.AddListener(incoming)
	t.Cleanup(func() {
		registry.Close()
		client.Close()
		incoming.Close()
		buffer.Close()
	})
	return &handshakeFixture{addr: listener.Addr().String(), client: client, registry: registry}
}

// dialHandshake sends a plaintext handshake for infoHash and returns the connection.
func (f *handshakeFixture) dialHandshake(t *testing.T, infoHash metainfo.Hash) net.Conn {
	t.Helper()
	return dialPlaintextHandshake(t, f.addr, infoHash)
}

// dialPlaintextHandshake connects to addr and sends a plaintext handshake for infoHash.
func dialPlaintextHandshake(t *testing.T, addr string, infoHash metainfo.Hash) net.Conn {
	t.Helper()
	peer, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, handshakeLen)
	want[0] = byte(protocolLen)
	copy(want[1:], protocolName)
	copy(want[infoHashStart:infoHashEnd], infoHash[:])
	for i := peerIDStart; i < peerIDEnd; i++ {
		want[i] = byte(i)
	}
	if _, err := peer.Write(want); err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestRegisteredHashIsReplayedToClient(t *testing.T) {
	f := newHandshakeFixture(t)
	infoHash := testInfoHash(0x11)
	session, reg, err := f.registry.Register(infoHash, nil, testLeaseDuration)
	if err != nil || !reg.created {
		t.Fatalf("Register = created %t, err %v; want created", reg.created, err)
	}

	peer := f.dialHandshake(t, infoHash)
	got := make([]byte, handshakeLen)
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatalf("read response handshake: %v", err)
	}
	if got[0] != byte(protocolLen) || string(got[1:1+protocolLen]) != protocolName {
		t.Fatalf("response is not a BitTorrent handshake: %x", got)
	}
	if !bytes.Equal(got[infoHashStart:infoHashEnd], infoHash[:]) {
		t.Fatalf("response info hash = %x, want %x", got[infoHashStart:infoHashEnd], infoHash)
	}

	tor, ok := f.client.Torrent(infoHash)
	if !ok || tor != session.torrent {
		t.Fatal("client torrent is not the registered session's torrent")
	}
}

func TestUnregisteredHashIsRejectedWithoutTorrent(t *testing.T) {
	f := newHandshakeFixture(t)
	infoHash := testInfoHash(0x22)

	peer := f.dialHandshake(t, infoHash)
	// The listener closes the connection before anacrolix sees it, so no response arrives.
	got := make([]byte, handshakeLen)
	if n, err := io.ReadFull(peer, got); err == nil {
		t.Fatalf("read %d bytes from rejected handshake, want connection closed", n)
	}

	if _, ok := f.client.Torrent(infoHash); ok {
		t.Fatal("unregistered handshake created a client torrent")
	}
	if f.registry.Len() != 0 {
		t.Fatalf("registry has %d sessions after unregistered handshake, want 0", f.registry.Len())
	}
}

func TestDroppedHashIsRejectedAfterDrop(t *testing.T) {
	f := newHandshakeFixture(t)
	infoHash := testInfoHash(0x33)
	if _, _, err := f.registry.Register(infoHash, nil, testLeaseDuration); err != nil {
		t.Fatal(err)
	}
	if !f.registry.Drop(infoHash) {
		t.Fatal("Drop reported no session")
	}

	peer := f.dialHandshake(t, infoHash)
	got := make([]byte, handshakeLen)
	if n, err := io.ReadFull(peer, got); err == nil {
		t.Fatalf("read %d bytes from handshake for dropped hash, want connection closed", n)
	}
	if _, ok := f.client.Torrent(infoHash); ok {
		t.Fatal("handshake for dropped hash recreated the client torrent")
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
