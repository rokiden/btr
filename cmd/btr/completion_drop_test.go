package main

import (
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// TestCompletionDropWaitsForAllMastersThenDropsSession proves that one complete master does not end
// the session while another connected master is incomplete. Once the second master reports every
// piece, the whole session is dropped promptly: storage/buffer are released, peer connections close,
// the tracker receives stopped, expiry accounting stays at zero, and a later PUT creates a new
// session.
func TestCompletionDropWaitsForAllMastersThenDropsSession(t *testing.T) {
	tt := newMemTorrent(t, 2)
	tracker := newLocalTracker(t)

	cfg := testConfig(t)
	allow, err := parseCIDRs(testMasterIP + "/32," + secondMasterIP + "/32")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MasterAllowlist = allow
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)
	waitForListener(t, cfg.ControlAPIListenAddr)
	waitForListener(t, cfg.BitTorrentListenAddr)

	body := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":300}`, tracker.announceURL())
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, body); status != http.StatusCreated {
		t.Fatalf("control API PUT status = %d, want 201", status)
	}
	waitFor(t, "tracker started announce", func() bool {
		return tracker.countEvent(tt.hash, "started") == 1
	})
	s, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("registered session missing")
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	source, sourceReceived, _ := newSwarmSource(t, tt, testPublicIP)
	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	source.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})

	// Connect the incomplete master first, so the complete master never appears as the only master.
	// Both start with an empty bitfield.
	incomplete := dialRawPeerWithID(t, relay, secondMasterIP, tt.hash, false, "-BTRTEST-00000000002")
	incomplete.awaitHandshake()
	incomplete.send(bitfieldMsg(8))
	complete := dialRawPeerWithID(t, relay, testMasterIP, tt.hash, false, "-BTRTEST-00000000003")
	complete.awaitHandshake()
	complete.send(bitfieldMsg(8))
	waitFor(t, "relay to record both masters with no pieces", func() bool {
		snap := a.availability.Snapshot(s.torrent)
		if !snap.MetadataKnown || len(snap.Masters) != 2 || len(snap.PieceMasters) != tt.numPieces() {
			return false
		}
		for _, n := range snap.PieceMasters {
			if n != 0 {
				return false
			}
		}
		return true
	})

	// The first master reports every piece while the second still lacks all of them. The relay must
	// keep the session and fetch the pieces the second master needs.
	complete.send(haveMsg(0))
	complete.send(haveMsg(1))
	waitFor(t, "relay to record the complete master's pieces", func() bool {
		snap := a.availability.Snapshot(s.torrent)
		if !snap.MetadataKnown || len(snap.Masters) != 2 || len(snap.PieceMasters) != tt.numPieces() {
			return false
		}
		for _, n := range snap.PieceMasters {
			if n != 1 {
				return false
			}
		}
		return true
	})
	waitFor(t, "relay to fetch pieces the incomplete master needs", func() bool {
		for i := 0; i < tt.numPieces(); i++ {
			st := s.storage.pieceStatus(i)
			if !st.Buffered || !st.Complete {
				return false
			}
		}
		stats := a.buffer.Stats()
		return stats.Pieces == tt.numPieces() &&
			stats.UsedBytes == int64(len(tt.data)) &&
			stats.OpenTorrents == 1
	})
	if sourceReceived.count(pp.Request) == 0 {
		t.Fatal("public source received no piece requests for the incomplete master")
	}

	// One complete master plus one incomplete active master is not completion.
	if got, ok := a.registry.Lookup(tt.hash); !ok || got != s {
		t.Fatal("session dropped while one connected master was still incomplete")
	}
	if stopped := tracker.countEvent(tt.hash, "stopped"); stopped != 0 {
		t.Fatalf("tracker stopped announces before completion = %d, want 0", stopped)
	}
	if active, expired := a.registry.leaseMetrics(); active != 1 || expired != 0 {
		t.Fatalf("lease metrics with one incomplete master = active %d, expired %d; want 1, 0", active, expired)
	}
	for name, p := range map[string]*rawPeer{"complete": complete, "incomplete": incomplete} {
		select {
		case <-p.done:
			t.Fatalf("%s master connection closed before completion", name)
		default:
		}
	}

	// The second master reports all pieces. Every connected master now has every piece, so the entire
	// session must drop, not merely release buffered pieces.
	incomplete.send(haveMsg(0))
	incomplete.send(haveMsg(1))
	waitFor(t, "completion drop to release storage and buffered pieces", func() bool {
		stats := a.buffer.Stats()
		return stats.OpenTorrents == 0 && stats.Pieces == 0 && stats.UsedBytes == 0 && stats.FreeBytes == stats.CapacityBytes
	})
	if _, ok := a.registry.Lookup(tt.hash); ok {
		t.Fatal("session still registered after completion drop")
	}
	waitFor(t, "completion drop to close the complete master connection", func() bool {
		select {
		case <-complete.done:
			return true
		default:
			return false
		}
	})
	waitFor(t, "completion drop to close the incomplete master connection", func() bool {
		select {
		case <-incomplete.done:
			return true
		default:
			return false
		}
	})
	waitFor(t, "completion drop to close the public source connection", func() bool {
		return len(source.PeerConns()) == 0
	})
	waitFor(t, "tracker stopped announce after completion drop", func() bool {
		return tracker.countEvent(tt.hash, "stopped") == 1
	})
	if recs := tracker.records(tt.hash); len(recs) < 2 || recs[0].event != "started" || recs[len(recs)-1].event != "stopped" {
		t.Fatalf("tracker events = %+v, want started first and stopped last", recs)
	}
	active, expired := a.registry.leaseMetrics()
	if active != 0 || expired != 0 {
		t.Fatalf("lease metrics after completion drop = active %d, expired %d; want 0, 0", active, expired)
	}
	metricsValues := parseMetricLines(scrapeMetrics(t, cfg.MetricsListenAddr))
	requireMetric(t, metricsValues, "btr_leases_expired_total", nil, 0)

	// A later PUT after completion creates a new session, not a renewal of the dropped one.
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, body); status != http.StatusCreated {
		t.Fatalf("control API PUT after completion status = %d, want 201", status)
	}
	fresh, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("session missing after PUT following completion")
	}
	if fresh == s {
		t.Fatal("PUT after completion reused the dropped session")
	}
	select {
	case <-s.torrent.Closed():
	default:
		t.Fatal("dropped session torrent is still open after replacement PUT")
	}
	if active, expired := a.registry.leaseMetrics(); active != 1 || expired != 0 {
		t.Fatalf("lease metrics after replacement PUT = active %d, expired %d; want 1, 0", active, expired)
	}
}

// TestCompletionDropIgnoresStaleSession protects against a delayed completion callback removing a
// replacement session for the same hash. Completion drops must not increment the expiry counter.
func TestCompletionDropIgnoresStaleSession(t *testing.T) {
	f := newRegistryFixture(t, 2, 2)
	h := testInfoHash(0xe1)
	old := f.register(t, h, nil)

	if !f.registry.dropCompletedSession(old) {
		t.Fatal("completion drop of current session reported no drop")
	}
	if f.registry.Contains(h) {
		t.Fatal("completed session is still registered")
	}
	if active, expired := f.registry.leaseMetrics(); active != 0 || expired != 0 {
		t.Fatalf("lease metrics after completion drop = active %d, expired %d; want 0, 0", active, expired)
	}

	replacement := f.register(t, h, nil)
	if f.registry.dropCompletedSession(old) {
		t.Fatal("stale completion callback dropped the replacement session")
	}
	if got, ok := f.registry.Lookup(h); !ok || got != replacement {
		t.Fatal("stale completion callback changed the replacement session")
	}
	if stats := f.buffer.Stats(); stats.OpenTorrents != 1 {
		t.Fatalf("open handles after stale completion callback = %d, want 1", stats.OpenTorrents)
	}
	if active, expired := f.registry.leaseMetrics(); active != 1 || expired != 0 {
		t.Fatalf("lease metrics after stale completion callback = active %d, expired %d; want 1, 0", active, expired)
	}

	if !f.registry.dropCompletedSession(replacement) {
		t.Fatal("completion drop of replacement session reported no drop")
	}
	if f.registry.Contains(h) {
		t.Fatal("replacement session still registered after completion drop")
	}
	if active, expired := f.registry.leaseMetrics(); active != 0 || expired != 0 {
		t.Fatalf("lease metrics after replacement completion drop = active %d, expired %d; want 0, 0", active, expired)
	}
}

// completionRaceFixture wires a real availability tracker to an unstarted scheduler and a registry
// session, so completion tests can pause the tracker queue deterministically between queueing and
// applying an event.
type completionRaceFixture struct {
	registry  *torrentRegistry
	buffer    *pieceBuffer
	tracker   *availabilityTracker
	scheduler *demandScheduler
	session   *torrentSession
	master    *fakePeer
}

func newCompletionRaceFixture(t *testing.T) *completionRaceFixture {
	t.Helper()
	tt := newMemTorrent(t, 2)
	f := newRegistryFixture(t, 8, 2)
	tracker := newAvailabilityTracker()
	scheduler := newUnstartedDemandScheduler(f.buffer, tracker)
	t.Cleanup(func() {
		scheduler.Close()
		tracker.Close()
	})
	f.registry.setScheduler(scheduler)

	s := f.register(t, tt.hash, nil)
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	master := &fakePeer{t: s.torrent}
	addFakeMaster(tracker, master)
	sendMetadata(tracker, s.torrent, tt.numPieces())
	sendMessage(t, tracker, master, haveAllMsg())
	flushAvailability(t, tracker)
	snap := tracker.Snapshot(s.torrent)
	if !allMastersComplete(snap, tt.numPieces()) {
		t.Fatalf("setup: snapshot = %+v, want one complete master", snap)
	}
	if !f.registry.Contains(tt.hash) {
		t.Fatal("setup: session missing before reconcile")
	}
	return &completionRaceFixture{
		registry:  f.registry,
		buffer:    f.buffer,
		tracker:   tracker,
		scheduler: scheduler,
		session:   s,
		master:    master,
	}
}

// pauseAvailabilityRun blocks the tracker run goroutine in notifyChange after a completed batch, while
// leaving smu free for Snapshot and the queue free to accept events without applying them.
func pauseAvailabilityRun(t *testing.T, a *availabilityTracker) func() {
	t.Helper()
	blocked := make(chan struct{})
	unblock := make(chan struct{})
	var blockOnce sync.Once
	var unblockOnce sync.Once
	release := func() { unblockOnce.Do(func() { close(unblock) }) }
	t.Cleanup(release)
	a.setOnChange(func() {
		blockOnce.Do(func() {
			close(blocked)
			<-unblock
		})
	})
	// A fresh event guarantees a notifyChange call reaches the blocking callback even if the previous
	// batch already passed its notification.
	a.push(availabilityEvent{kind: eventBarrier, barrier: make(chan struct{})})
	waitDone(t, blocked, "tracker run to pause after a batch")
	return release
}

func waitForQueuedEvent(t *testing.T, a *availabilityTracker, kind availabilityEventKind) {
	t.Helper()
	waitFor(t, fmt.Sprintf("tracker queue to contain event kind %d", kind), func() bool {
		a.qmu.Lock()
		defer a.qmu.Unlock()
		for _, ev := range a.queue {
			if ev.kind == kind {
				return true
			}
		}
		return false
	})
}

func (f *completionRaceFixture) reconcileWithQueuedSnapshot(t *testing.T, release func()) {
	t.Helper()
	reconciled := make(chan struct{})
	go func() {
		f.scheduler.reconcile()
		close(reconciled)
	}()
	waitForQueuedEvent(t, f.tracker, eventSnapshot)
	release()
	waitDone(t, reconciled, "scheduler reconcile with synchronized snapshot")
}

// TestCompletionDropRevalidatesAfterQueuedSecondMaster proves a second master whose add event is
// already queued but not yet applied stops completion from dropping the session. A plain stale
// Snapshot would still show the single complete master; the scheduler's synchronized snapshot applies
// the queued add before checking all masters.
func TestCompletionDropRevalidatesAfterQueuedSecondMaster(t *testing.T) {
	f := newCompletionRaceFixture(t)
	release := pauseAvailabilityRun(t, f.tracker)

	second := &fakePeer{t: f.session.torrent}
	addFakeMaster(f.tracker, second)
	stale := f.tracker.Snapshot(f.session.torrent)
	if len(stale.Masters) != 1 || !allMastersComplete(stale, stale.NumPieces) {
		t.Fatalf("stale snapshot = %+v, want one complete master before the queued add applies", stale)
	}

	f.reconcileWithQueuedSnapshot(t, release)

	if _, ok := f.registry.Lookup(f.session.infoHash); !ok {
		t.Fatal("scheduler dropped the session using a stale snapshot with a queued second master")
	}
	snap := f.tracker.Snapshot(f.session.torrent)
	if len(snap.Masters) != 2 {
		t.Fatalf("post-barrier masters = %d, want 2", len(snap.Masters))
	}
	if allMastersComplete(snap, snap.NumPieces) {
		t.Fatal("second master with no claims should keep the session incomplete")
	}
}

// TestCompletionDropRevalidatesAfterQueuedHaveNone proves a HAVE_NONE claim already queued but not yet
// applied stops completion from dropping the session. The synchronized snapshot applies HAVE_NONE and
// revalidates that the master is no longer complete.
func TestCompletionDropRevalidatesAfterQueuedHaveNone(t *testing.T) {
	f := newCompletionRaceFixture(t)
	release := pauseAvailabilityRun(t, f.tracker)

	sendMessage(t, f.tracker, f.master, haveNoneMsg())
	stale := f.tracker.Snapshot(f.session.torrent)
	if len(stale.Masters) != 1 || !allMastersComplete(stale, stale.NumPieces) {
		t.Fatalf("stale snapshot = %+v, want one complete master before the queued HAVE_NONE applies", stale)
	}

	f.reconcileWithQueuedSnapshot(t, release)

	if _, ok := f.registry.Lookup(f.session.infoHash); !ok {
		t.Fatal("scheduler dropped the session using a stale snapshot with a queued HAVE_NONE")
	}
	snap := f.tracker.Snapshot(f.session.torrent)
	if len(snap.Masters) != 1 || allMastersComplete(snap, snap.NumPieces) {
		t.Fatalf("post-barrier snapshot = %+v, want one incomplete master", snap)
	}
	for p, n := range snap.PieceMasters {
		if n != 0 {
			t.Fatalf("post-barrier PieceMasters[%d] = %d, want 0", p, n)
		}
	}
}

// TestCompletionDropRevalidatesAfterQueuedPeerClosed proves a close event already queued before the
// completion check stops completion from dropping the session. The stale snapshot still shows one
// complete master, but the synchronized snapshot applies the close first, leaving zero connected
// masters; zero masters is never completion.
func TestCompletionDropRevalidatesAfterQueuedPeerClosed(t *testing.T) {
	f := newCompletionRaceFixture(t)
	release := pauseAvailabilityRun(t, f.tracker)

	f.tracker.push(availabilityEvent{kind: eventPeerClosed, peer: f.master})
	stale := f.tracker.Snapshot(f.session.torrent)
	if len(stale.Masters) != 1 || !allMastersComplete(stale, stale.NumPieces) {
		t.Fatalf("stale snapshot = %+v, want one complete master before the queued close applies", stale)
	}
	waitForQueuedEvent(t, f.tracker, eventPeerClosed)

	f.reconcileWithQueuedSnapshot(t, release)

	if got, ok := f.registry.Lookup(f.session.infoHash); !ok || got != f.session {
		t.Fatal("scheduler dropped the session after a queued peer close left zero masters")
	}
	snap := f.tracker.Snapshot(f.session.torrent)
	if len(snap.Masters) != 0 {
		t.Fatalf("post-barrier masters = %d, want 0", len(snap.Masters))
	}
	if !snap.MetadataKnown || snap.NumPieces != stale.NumPieces || len(snap.PieceMasters) != stale.NumPieces {
		t.Fatalf("post-barrier snapshot = %+v, want metadata for %d pieces", snap, stale.NumPieces)
	}
	for p, n := range snap.PieceMasters {
		if n != 0 {
			t.Fatalf("post-barrier PieceMasters[%d] = %d, want 0", p, n)
		}
	}
	if stats := f.buffer.Stats(); stats.OpenTorrents != 1 {
		t.Fatalf("open torrents after queued peer close = %d, want 1", stats.OpenTorrents)
	}
}

// TestCompletionDropTriggersOnCompletePostBarrierSnapshot proves the synchronized snapshot path still
// drops a session when the queued events have been applied and every connected master is genuinely
// complete.
func TestCompletionDropTriggersOnCompletePostBarrierSnapshot(t *testing.T) {
	f := newCompletionRaceFixture(t)
	release := pauseAvailabilityRun(t, f.tracker)

	// Queue an idempotent claim so the barrier processes a real queued event before the snapshot.
	sendMessage(t, f.tracker, f.master, haveAllMsg())
	stale := f.tracker.Snapshot(f.session.torrent)
	if !allMastersComplete(stale, stale.NumPieces) {
		t.Fatalf("stale snapshot = %+v, want one complete master before the queued claim applies", stale)
	}

	f.reconcileWithQueuedSnapshot(t, release)

	if _, ok := f.registry.Lookup(f.session.infoHash); ok {
		t.Fatal("session still registered after a genuinely complete post-barrier snapshot")
	}
	if stats := f.buffer.Stats(); stats.OpenTorrents != 0 {
		t.Fatalf("open torrents after completion drop = %d, want 0", stats.OpenTorrents)
	}
}
