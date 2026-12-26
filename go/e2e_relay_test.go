package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	pp "github.com/anacrolix/torrent/peer_protocol"
)

// TestRelayEndToEndRegistrationDeliverySuppressionReleaseAndLeaseExpiry runs the complete relay
// flow with local in-process peers and a local HTTP tracker. It uses no public DHT bootstrap nodes,
// trackers, or peers. A torrent is registered through the control API before any master connects;
// a tracker-discovered public source supplies the pieces the master lacks; the master downloads one
// of them over the wire; a public peer's upload request is denied; the delivered piece is released
// after the master reports it; and lease expiry releases the remaining buffered pieces and tears down
// the session, peer connections, and tracker state.
func TestRelayEndToEndRegistrationDeliverySuppressionReleaseAndLeaseExpiry(t *testing.T) {
	tt := newMemTorrent(t, 3)
	tracker := newLocalTracker(t)
	_, source, sourceReceived, sourceAddr := newDiscoverableSource(t, tt, testPublicIP)
	tracker.addPeer(tt.hash, sourceAddr)

	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)
	waitForListener(t, cfg.ControlAPIListenAddr)
	waitForListener(t, cfg.BitTorrentListenAddr)

	// Register through the control API before any master is connected. The tracker is local and the
	// public source is a local loopback torrent that the relay discovers through it.
	longBody := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":300}`, tracker.announceURL())
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, longBody); status != http.StatusCreated {
		t.Fatalf("control API PUT status = %d, want 201", status)
	}
	s, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("registered session missing")
	}
	if got := a.availability.Snapshot(s.torrent).Masters; len(got) != 0 {
		t.Fatalf("masters before master connection = %d, want 0", len(got))
	}

	waitFor(t, "tracker started announce after control API registration", func() bool {
		return tracker.countEvent(tt.hash, "started") == 1
	})
	waitFor(t, "metadata from tracker-discovered public source before any master connects", func() bool {
		return s.torrent.Info() != nil
	})
	waitFor(t, "relay connection to public source", func() bool {
		return len(s.torrent.PeerConns()) == 1 && len(source.PeerConns()) == 1
	})
	publicClass := ""
	for _, pc := range s.torrent.PeerConns() {
		publicClass = string(pc.PeerClass())
	}
	if publicClass != string(peerClassSwarm) {
		t.Fatalf("public source class = %q, want %q", publicClass, peerClassSwarm)
	}
	if got := a.availability.Snapshot(s.torrent).Masters; len(got) != 0 {
		t.Fatalf("masters after discovery = %d, want 0", len(got))
	}

	// With no connected master there is no demand. The scheduler runs behind an internal wake loop
	// with no exposed reconciliation barrier, so use a bounded observation window, then confirm the
	// public source supplied no data and received no piece requests.
	time.Sleep(150 * time.Millisecond)
	if got := s.torrent.BytesCompleted(); got != 0 {
		t.Fatalf("relay completed %d bytes before a master connected", got)
	}
	if stats := a.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("buffer used before a master connected: %+v", stats)
	}
	if n := sourceReceived.count(pp.Request); n != 0 {
		t.Fatalf("public source received %d requests before a master connected", n)
	}
	requireAbsent(t, sourceReceived, "pre-master discovery", pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece)

	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	master := dialRawPeer(t, relay, testMasterIP, tt.hash, false)
	master.awaitHandshake()
	// The master starts with no pieces, so every piece is missing from it. It sends an empty
	// bitfield immediately, so the availability view is explicit before delivery starts.
	master.send(bitfieldMsg(8))
	waitFor(t, "relay to record the master's empty bitfield", func() bool {
		snap := a.availability.Snapshot(s.torrent)
		if !snap.MetadataKnown || len(snap.Masters) != 1 || len(snap.PieceMasters) != 3 {
			return false
		}
		for _, n := range snap.PieceMasters {
			if n != 0 {
				return false
			}
		}
		return true
	})

	waitFor(t, "relay to fetch the pieces missing from the master via the public source", func() bool {
		for i := 0; i < tt.numPieces(); i++ {
			if !s.storage.pieceStatus(i).Complete {
				return false
			}
		}
		return true
	})
	waitFor(t, "public source to receive piece requests after a master supplied demand", func() bool {
		return sourceReceived.count(pp.Request) > 0
	})
	if stats := a.buffer.Stats(); stats.Pieces != 3 || stats.UsedBytes != 3*testPieceLength {
		t.Fatalf("buffer after fetching missing pieces = %+v, want 3 pieces/%d bytes", stats, 3*testPieceLength)
	}
	requireAbsent(t, sourceReceived, "public source supplying pieces", pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece)

	// A public peer requests a buffered piece. It must be rejected and receive no availability or
	// piece payload. Closing it from the relay provides a barrier for all frames sent to it.
	publicPeer := dialRawPeer(t, relay, testPublicIP, tt.hash, true)
	publicPeer.awaitHandshake()
	publicPeer.awaitMessage("HaveNone for the fast public peer", ofType(pp.HaveNone))
	publicPeer.send(pp.Message{Type: pp.Interested})
	publicPeer.send(pp.Message{Type: pp.Request, Index: 1, Begin: 0, Length: testChunk})
	publicPeer.awaitMessage("reject for a buffered piece requested by a public peer", func(m pp.Message) bool {
		return m.Type == pp.Reject && m.Index == 1 && m.Begin == 0
	})
	publicPeer.closeFromRelay()
	requireNoneOf(t, publicPeer, swarmDenied...)

	// The master is allowed to download the buffered piece.
	master.send(pp.Message{Type: pp.Interested})
	master.awaitMessage("unchoke for the master", ofType(pp.Unchoke))
	for begin := 0; begin < testPieceLength; begin += testChunk {
		master.send(pp.Message{Type: pp.Request, Index: 1, Begin: pp.Integer(begin), Length: testChunk})
	}
	waitFor(t, "master to receive every chunk of piece 1", func() bool {
		seen := make(map[int]bool)
		for _, m := range master.received() {
			if m.Type == pp.Piece && m.Index == 1 {
				seen[int(m.Begin)] = true
			}
		}
		for begin := 0; begin < testPieceLength; begin += testChunk {
			if !seen[begin] {
				return false
			}
		}
		return true
	})
	pieceData := make([]byte, testPieceLength)
	seen := make(map[int]bool)
	for _, m := range master.received() {
		if m.Type != pp.Piece || m.Index != 1 {
			continue
		}
		begin := int(m.Begin)
		if begin < 0 || begin+len(m.Piece) > len(pieceData) {
			t.Fatalf("master received piece 1 with invalid chunk begin=%d len=%d", begin, len(m.Piece))
		}
		copy(pieceData[begin:], m.Piece)
		seen[begin] = true
	}
	for begin := 0; begin < testPieceLength; begin += testChunk {
		if !seen[begin] {
			t.Fatalf("master missing chunk at begin %d of piece 1", begin)
		}
	}
	if !bytes.Equal(pieceData, tt.piece(1)) {
		t.Fatal("piece 1 delivered to the master differs from the public source data")
	}

	// The master has received every chunk but has not reported having the piece yet. The relay must
	// retain the complete piece and keep the whole buffer occupied until that availability arrives.
	if st := s.storage.pieceStatus(1); !st.Buffered || !st.Complete {
		t.Fatalf("piece 1 status after delivery but before master HAVE = %+v, want buffered and complete", st)
	}
	if stats := a.buffer.Stats(); stats.Pieces != 3 || stats.UsedBytes != 3*testPieceLength {
		t.Fatalf("buffer after delivery but before master HAVE = %+v, want 3 pieces/%d bytes", stats, 3*testPieceLength)
	}

	// The master reports piece 1. Only that delivered piece is released; pieces 0 and 2 remain
	// buffered for the connected master.
	master.send(haveMsg(1))
	waitFor(t, "relay to release delivered piece 1 while retaining the master's other pieces", func() bool {
		if s.storage.pieceStatus(1).Buffered {
			return false
		}
		st0 := s.storage.pieceStatus(0)
		st2 := s.storage.pieceStatus(2)
		stats := a.buffer.Stats()
		return st0.Buffered && st0.Complete && st2.Buffered && st2.Complete &&
			stats.Pieces == 2 && stats.UsedBytes == 2*testPieceLength
	})

	// Renew the same session with a one-second lease so expiry happens promptly. The session is
	// retained by the idempotent update, and pieces 0 and 2 stay buffered until expiry tears it down.
	shortBody := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":1}`, tracker.announceURL())
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, shortBody); status != http.StatusOK {
		t.Fatalf("control API renew status = %d, want 200", status)
	}

	// Immediately after renewal, before the deadline, the same session, master connection, buffered
	// pieces, and active lease must all still be present. This rules out teardown caused by the PUT,
	// a disconnect, or premature expiry.
	renewed, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("session missing immediately after lease renewal")
	}
	if renewed != s {
		t.Fatal("lease renewal replaced the active session")
	}
	select {
	case <-master.done:
		t.Fatal("master connection closed immediately after lease renewal")
	default:
	}
	masterActive := false
	for _, pc := range renewed.torrent.PeerConns() {
		host, _, err := net.SplitHostPort(pc.RemoteAddr.String())
		if err == nil && host == testMasterIP {
			masterActive = true
			break
		}
	}
	if !masterActive {
		t.Fatal("master connection is no longer active immediately after lease renewal")
	}
	if s.storage.pieceStatus(1).Buffered {
		t.Fatal("released piece 1 reappeared after lease renewal")
	}
	st0 := s.storage.pieceStatus(0)
	st2 := s.storage.pieceStatus(2)
	if !st0.Buffered || !st0.Complete || !st2.Buffered || !st2.Complete {
		t.Fatalf("remaining pieces after lease renewal: piece0=%+v piece2=%+v, want both buffered and complete", st0, st2)
	}
	if stats := a.buffer.Stats(); stats.Pieces != 2 || stats.UsedBytes != 2*testPieceLength {
		t.Fatalf("buffer immediately after lease renewal = %+v, want 2 pieces/%d bytes", stats, 2*testPieceLength)
	}
	if active, expired := a.registry.leaseMetrics(); active != 1 || expired != 0 {
		t.Fatalf("lease metrics immediately after renewal = active %d, expired %d; want 1, 0", active, expired)
	}

	// Check timer-driven teardown directly through the buffer and connections before any registry
	// lookup that could expire the session lazily.
	waitFor(t, "lease expiry to release the remaining buffered pieces and close the storage handle", func() bool {
		stats := a.buffer.Stats()
		return stats.Pieces == 0 && stats.UsedBytes == 0 && stats.OpenTorrents == 0
	})
	waitFor(t, "lease expiry to close the master connection", func() bool {
		select {
		case <-master.done:
			return true
		default:
			return false
		}
	})
	waitFor(t, "lease expiry to close the public source connection", func() bool {
		return len(source.PeerConns()) == 0
	})
	waitFor(t, "tracker stopped announce after lease expiry", func() bool {
		return tracker.countEvent(tt.hash, "stopped") == 1
	})
	if _, ok := a.registry.Lookup(tt.hash); ok {
		t.Fatal("session still registered after lease expiry")
	}
	active, expired := a.registry.leaseMetrics()
	if active != 0 || expired != 1 {
		t.Fatalf("lease metrics after expiry = active %d, expired %d; want 0, 1", active, expired)
	}
	if recs := tracker.records(tt.hash); len(recs) < 2 || recs[0].event != "started" || recs[len(recs)-1].event != "stopped" {
		t.Fatalf("tracker events = %+v, want started first and stopped last", recs)
	}
	requireAbsent(t, sourceReceived, "whole relay flow", pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece)
}
