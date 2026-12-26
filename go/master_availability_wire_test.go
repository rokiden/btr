package main

import (
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// availabilityRelay is a gate with the tracker installed, on loopback. A recorder placed after the tracker's
// callback counts the peer-wire messages the client receives. Once the count reaches what the test sent, the
// tracker has queued all of them, and settle applies them.
type availabilityRelay struct {
	t         *testing.T
	gate      *gate
	tracker   *availabilityTracker
	torrent   *torrent.Torrent
	infoBytes []byte
	// metadataSet records that the test gave the session metadata. settle then waits for the tracker's
	// watcher to apply its metadata notification, which runs asynchronously on the first master add.
	metadataSet bool
	sent        atomic.Int64
	received    atomic.Int64
}

func newAvailabilityRelay(t *testing.T) *availabilityRelay {
	t.Helper()
	tr := newAvailabilityTracker()
	r := &availabilityRelay{t: t, tracker: tr}
	r.gate = newGate(t, gateOptions{configure: func(cfg *torrent.ClientConfig) {
		tr.install(cfg)
		tracked := cfg.Callbacks.ReadMessage
		cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
			tracked(pc, msg)
			if !msg.Keepalive {
				r.received.Add(1)
			}
		}
	}})
	// Registered after the gate, so it runs before the gate closes the client. A callback waiting for queue
	// room must be released before the client waits for its connections.
	t.Cleanup(tr.Close)
	return r
}

// awaitRelayDisconnect fails unless the relay closes p's connection.
func awaitRelayDisconnect(t *testing.T, p *rawPeer) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the relay to disconnect the master")
	}
}

// register registers tt's hash without metadata and returns its session torrent.
func (r *availabilityRelay) register(tt *memTorrent) *torrent.Torrent {
	r.t.Helper()
	s, _, err := r.gate.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		r.t.Fatalf("Register: %v", err)
	}
	r.torrent = s.torrent
	r.infoBytes = tt.infoBytes
	return s.torrent
}

// setMetadata gives the session its metadata, and waits for the library to announce it.
func (r *availabilityRelay) setMetadata() {
	r.t.Helper()
	if err := r.torrent.SetInfoBytes(r.infoBytes); err != nil {
		r.t.Fatalf("SetInfoBytes: %v", err)
	}
	<-r.torrent.GotInfo()
	r.metadataSet = true
}

// send writes msgs to p from the test goroutine.
func (r *availabilityRelay) send(p *rawPeer, msgs ...pp.Message) {
	for _, m := range msgs {
		r.sent.Add(1)
		p.send(m)
	}
}

// settle waits until the relay has received every message sent so far, then applies the tracker's queue.
func (r *availabilityRelay) settle() {
	r.t.Helper()
	want := r.sent.Load()
	waitFor(r.t, "relay to receive every sent message", func() bool { return r.received.Load() >= want })
	flushAvailability(r.t, r.tracker)
	if r.metadataSet {
		waitFor(r.t, "tracker to apply the metadata notification", func() bool { return r.snapshot().MetadataKnown })
	}
}

func (r *availabilityRelay) snapshot() AvailabilitySnapshot {
	return r.tracker.Snapshot(r.torrent)
}

// requireMasterCount waits until n masters are connected, then returns the snapshot.
func (r *availabilityRelay) requireMasterCount(what string, n int) AvailabilitySnapshot {
	r.t.Helper()
	waitFor(r.t, what, func() bool { return len(r.snapshot().Masters) == n })
	return r.snapshot()
}

// TestPreMetadataClaimsNormalizeOverWire sends claims before the relay has metadata, then the metadata, over a
// real connection. The state must match the reference model once the metadata is known.
func TestPreMetadataClaimsNormalizeOverWire(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	master := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	master.awaitHandshake()

	// Bits 6 is a spare bit past the four pieces. HAVE 9 is past them too. Both are held until metadata.
	pre := []pp.Message{haveAllMsg(), bitfieldMsg(8, 0, 2, 6), haveMsg(3), haveMsg(9)}
	r.send(master, pre...)
	r.settle()
	before := r.snapshot()
	if before.MetadataKnown || before.PieceMasters != nil {
		t.Fatalf("before metadata: MetadataKnown=%t PieceMasters=%v", before.MetadataKnown, before.PieceMasters)
	}
	if len(before.Masters) != 1 || before.Masters[0].HasAll || before.Masters[0].Pieces != nil {
		t.Fatalf("before metadata: masters %+v, want one master with no known pieces", before.Masters)
	}

	r.setMetadata()
	waitFor(t, "tracker to learn the metadata", func() bool { return r.snapshot().MetadataKnown })
	want := referenceSet(4, pre)
	snap := r.snapshot()
	requireCounts(t, snap, referenceCounts(4, want))
	requireMasterSets(t, snap, want)

	// A claim after metadata is applied directly.
	r.send(master, haveMsg(1))
	r.settle()
	want = referenceSet(4, append(pre, haveMsg(1)))
	requireMasterSets(t, r.snapshot(), want)
}

// TestMasterDisconnectCleansUpAndReconnectStartsFresh checks, over real connections, that a closed master's
// pieces leave the counts and that its reconnect starts with no claims.
func TestMasterDisconnectCleansUpAndReconnectStartsFresh(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	r.setMetadata()

	first := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	first.awaitHandshake()
	r.send(first, haveAllMsg())
	r.settle()

	second := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	second.awaitHandshake()
	r.send(second, bitfieldMsg(8, 1))
	r.settle()
	all := referenceSet(4, []pp.Message{haveAllMsg()})
	one := referenceSet(4, []pp.Message{bitfieldMsg(8, 1)})
	requireCounts(t, r.snapshot(), referenceCounts(4, all, one))

	first.conn.Close()
	snap := r.requireMasterCount("first master to be removed", 1)
	requireCounts(t, snap, referenceCounts(4, one))

	third := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	third.awaitHandshake()
	snap = r.requireMasterCount("reconnected master to appear", 2)
	requireCounts(t, snap, referenceCounts(4, one))
	requireMasterSets(t, snap, one, make([]bool, 4))

	r.send(third, haveMsg(0))
	r.settle()
	requireCounts(t, r.snapshot(), referenceCounts(4, one, referenceSet(4, []pp.Message{haveMsg(0)})))
}

// TestSwarmClaimsAreNotTracked sends availability from a swarm peer and from a master to the same torrent. Only
// the master's claims may appear.
func TestSwarmClaimsAreNotTracked(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	r.setMetadata()

	swarm := dialRawPeer(t, r.gate.addr, testPublicIP, tt.hash, true)
	swarm.awaitHandshake()
	r.send(swarm, bitfieldMsg(8, 0, 1, 2, 3), haveAllMsg(), haveMsg(1))

	master := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	master.awaitHandshake()
	r.send(master, haveMsg(2))
	r.settle()

	snap := r.snapshot()
	if len(snap.Masters) != 1 {
		t.Fatalf("%d masters tracked, want only the master connection", len(snap.Masters))
	}
	want := referenceSet(4, []pp.Message{haveMsg(2)})
	requireCounts(t, snap, referenceCounts(4, want))
	requireMasterSets(t, snap, want)
}

// TestConcurrentMastersDeliverClaims sends claims from three masters at once, with metadata already known.
// Each master's connection callbacks run on its own goroutine.
func TestConcurrentMastersDeliverClaims(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	r.setMetadata()

	scripts := [][]pp.Message{
		{bitfieldMsg(8, 0, 1), haveMsg(1), haveMsg(1)},
		{bitfieldMsg(8, 2), haveMsg(0)},
		{bitfieldMsg(8, 1, 2), haveMsg(3), haveMsg(3)},
	}
	peers := make([]*rawPeer, len(scripts))
	for i := range scripts {
		peers[i] = dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
		peers[i].awaitHandshake()
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(scripts))
	for i, script := range scripts {
		r.sent.Add(int64(len(script)))
		wg.Add(1)
		go func(p *rawPeer, script []pp.Message) {
			defer wg.Done()
			for _, m := range script {
				if _, err := p.conn.Write(m.MustMarshalBinary()); err != nil {
					errs <- fmt.Errorf("write %v: %w", m.Type, err)
					return
				}
			}
		}(peers[i], script)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	r.settle()

	var sets [][]bool
	for _, script := range scripts {
		sets = append(sets, referenceSet(4, script))
	}
	snap := r.snapshot()
	requireCounts(t, snap, referenceCounts(4, sets...))
	requireMasterSets(t, snap, sets...)
}

// TestPreMetadataOversizedHaveDisconnectsMaster sends a HAVE past unknownPieceLimit before metadata. The library
// keeps such a HAVE, because it cannot yet tell it is invalid, so the tracker must disconnect its master.
// The disconnect removes the master, and the reconnect after metadata starts with no claims.
func TestPreMetadataOversizedHaveDisconnectsMaster(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)

	kept := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	kept.awaitHandshake()
	r.send(kept, bitfieldMsg(8, 2))
	over := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	over.awaitHandshake()
	r.send(over, haveMsg(unknownPieceLimit))
	awaitRelayDisconnect(t, over)
	snap := r.requireMasterCount("oversized master to be removed", 1)
	if snap.MetadataKnown || snap.PieceMasters != nil {
		t.Fatalf("before metadata: MetadataKnown=%t PieceMasters=%v", snap.MetadataKnown, snap.PieceMasters)
	}

	r.setMetadata()
	waitFor(t, "tracker to learn the metadata", func() bool { return r.snapshot().MetadataKnown })
	fresh := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	fresh.awaitHandshake()
	snap = r.requireMasterCount("reconnected master to appear", 2)
	requireCounts(t, snap, referenceCounts(4, referenceSet(4, []pp.Message{bitfieldMsg(8, 2)}), make([]bool, 4)))

	r.send(fresh, haveMsg(1))
	r.settle()
	requireCounts(t, r.snapshot(), referenceCounts(4,
		referenceSet(4, []pp.Message{bitfieldMsg(8, 2)}),
		referenceSet(4, []pp.Message{haveMsg(1)})))
}

// TestInvalidHaveAfterMetadataDisconnectsMaster sends a HAVE past the piece count once metadata is known. The library
// drops that connection, and the tracker must remove the master's claims with it. The other master is unaffected.
func TestInvalidHaveAfterMetadataDisconnectsMaster(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	r.setMetadata()

	good := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	good.awaitHandshake()
	r.send(good, bitfieldMsg(8, 0))
	bad := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	bad.awaitHandshake()
	r.send(bad, haveMsg(1), haveMsg(4))
	awaitRelayDisconnect(t, bad)

	snap := r.requireMasterCount("invalid master to be removed", 1)
	requireCounts(t, snap, referenceCounts(4, referenceSet(4, []pp.Message{bitfieldMsg(8, 0)})))
}

// TestTorrentDropDisconnectsMastersAndClearsClaims drops a session with a connected master, the way the registry
// does when a lease ends. The library closes the master's connection, and the tracker forgets the torrent.
func TestTorrentDropDisconnectsMastersAndClearsClaims(t *testing.T) {
	tt := newMemTorrent(t, 4)
	r := newAvailabilityRelay(t)
	r.register(tt)
	r.setMetadata()

	master := dialRawPeer(t, r.gate.addr, testMasterIP, tt.hash, true)
	master.awaitHandshake()
	r.send(master, haveAllMsg())
	r.settle()
	requireCounts(t, r.snapshot(), referenceCounts(4, referenceSet(4, []pp.Message{haveAllMsg()})))

	if !r.gate.registry.Drop(tt.hash) {
		t.Fatal("Drop reported no session")
	}
	awaitRelayDisconnect(t, master)
	waitFor(t, "tracker to forget the dropped torrent", func() bool {
		snap := r.snapshot()
		return !snap.MetadataKnown && len(snap.Masters) == 0 && snap.PieceMasters == nil
	})
}

// TestStartAppWiresAvailabilityTracker runs the production app. A master connects through the app's listener
// and its claims reach the app's tracker. Close releases the tracker with the other resources.
func TestStartAppWiresAvailabilityTracker(t *testing.T) {
	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	a, err := startApp(cfg, t.TempDir())
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			a.Close()
		}
	}()

	tt := newMemTorrent(t, 4)
	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	relay, err := net.ResolveTCPAddr("tcp", cfg.BitTorrentListenAddr)
	if err != nil {
		t.Fatal(err)
	}
	master := dialRawPeer(t, relay, testMasterIP, tt.hash, true)
	master.awaitHandshake()
	// Claim only some pieces; claiming all of them would complete and drop the session.
	master.send(haveMsg(0))
	master.send(haveMsg(2))
	// The app has no message counter, so the test waits for the state. The final state is unique, so a
	// stale intermediate state cannot satisfy the check.
	waitFor(t, "app tracker to record the master's claims", func() bool {
		snap := a.availability.Snapshot(s.torrent)
		return len(snap.Masters) == 1 && snap.MetadataKnown && reflect.DeepEqual(snap.PieceMasters, []int{1, 0, 1, 0})
	})

	closed = true
	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close: %v", errs)
	}
	// After Close, the tracker ignores callbacks, and its goroutine has exited.
	a.availability.qmu.Lock()
	stopped := a.availability.closed
	a.availability.qmu.Unlock()
	if !stopped {
		t.Fatal("app close did not stop the availability tracker")
	}
}
