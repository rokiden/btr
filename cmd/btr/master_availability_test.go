package main

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// fakePeer stands in for a master connection. The tracker needs only the connection's torrent and its
// Close. A PeerConn's class can be set only inside the library, so these tests drive the tracker's queue
// directly. The wire-level tests in master_availability_wire_test.go use real connections.
type fakePeer struct {
	t      *torrent.Torrent
	closes atomic.Int32
	// closeGate, when set, holds Close until it is closed. It stands in for a library Close that waits on a lock.
	closeGate chan struct{}
}

func (p *fakePeer) Torrent() *torrent.Torrent { return p.t }

func (p *fakePeer) Close() error {
	p.closes.Add(1)
	if p.closeGate != nil {
		<-p.closeGate
	}
	return nil
}

// newFakeTorrent returns a torrent whose notifications never fire. Tests send metadata themselves.
func newFakeTorrent() *torrent.Torrent { return &torrent.Torrent{} }

func addFakeMaster(a *availabilityTracker, p *fakePeer) {
	a.push(availabilityEvent{kind: eventPeerAdded, peer: p})
}

func sendMetadata(a *availabilityTracker, t *torrent.Torrent, numPieces int) {
	a.push(availabilityEvent{kind: eventMetadata, torrent: t, numPieces: numPieces})
}

// sendMessage queues msg from p, as the ReadMessage callback does for a master.
func sendMessage(t *testing.T, a *availabilityTracker, p availabilityPeer, msg pp.Message) {
	t.Helper()
	a.pushClaim(p, mustClaim(t, msg))
}

func mustClaim(t *testing.T, msg pp.Message) peerClaim {
	t.Helper()
	c, ok := claimFromMessage(&msg)
	if !ok {
		t.Fatalf("message %v is not an availability claim", msg.Type)
	}
	return c
}

func haveMsg(index int) pp.Message {
	return pp.Message{Type: pp.Have, Index: pp.Integer(index)}
}

func haveAllMsg() pp.Message { return pp.Message{Type: pp.HaveAll} }

func haveNoneMsg() pp.Message { return pp.Message{Type: pp.HaveNone} }

// bitfieldMsg returns a Bitfield of length bits with the listed pieces set.
func bitfieldMsg(length int, set ...int) pp.Message {
	bf := make([]bool, length)
	for _, p := range set {
		bf[p] = true
	}
	return pp.Message{Type: pp.Bitfield, Bitfield: bf}
}

// flushAvailability returns once every event queued before the call has been applied.
func flushAvailability(t *testing.T, a *availabilityTracker) {
	t.Helper()
	done := make(chan struct{})
	a.push(availabilityEvent{kind: eventBarrier, barrier: done})
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("tracker did not apply its queue")
	}
}

// referenceSet applies msgs to a peer's claims of n pieces with the wire rules. It shares no code with the
// tracker, so tests compare the tracker with an independent model.
func referenceSet(n int, msgs []pp.Message) []bool {
	set := make([]bool, n)
	for _, m := range msgs {
		switch m.Type {
		case pp.Bitfield:
			for p := range set {
				set[p] = p < len(m.Bitfield) && m.Bitfield[p]
			}
		case pp.HaveAll:
			for p := range set {
				set[p] = true
			}
		case pp.HaveNone:
			for p := range set {
				set[p] = false
			}
		case pp.Have:
			if int(m.Index) < n {
				set[m.Index] = true
			}
		}
	}
	return set
}

// referenceCounts returns how many of the sets hold each of the n pieces.
func referenceCounts(n int, sets ...[]bool) []int {
	out := make([]int, n)
	for _, s := range sets {
		for p := 0; p < n; p++ {
			if s[p] {
				out[p]++
			}
		}
	}
	return out
}

func requireCounts(t *testing.T, snap AvailabilitySnapshot, want []int) {
	t.Helper()
	if !snap.MetadataKnown {
		t.Fatalf("metadata not known; want counts %v", want)
	}
	if !reflect.DeepEqual(snap.PieceMasters, want) {
		t.Fatalf("PieceMasters = %v, want %v", snap.PieceMasters, want)
	}
}

// requireMasterSets fails unless the snapshot's masters hold exactly the want sets, in any order.
func requireMasterSets(t *testing.T, snap AvailabilitySnapshot, want ...[]bool) {
	t.Helper()
	if len(snap.Masters) != len(want) {
		t.Fatalf("%d masters, want %d", len(snap.Masters), len(want))
	}
	got := make([]string, 0, len(snap.Masters))
	for _, m := range snap.Masters {
		got = append(got, fmt.Sprint(m.Pieces))
	}
	wantText := make([]string, 0, len(want))
	for _, w := range want {
		wantText = append(wantText, fmt.Sprint(w))
	}
	sort.Strings(got)
	sort.Strings(wantText)
	if !reflect.DeepEqual(got, wantText) {
		t.Fatalf("master pieces = %v, want %v", got, wantText)
	}
}

func TestBitfieldPackingAndParsing(t *testing.T) {
	bf := make([]bool, 16)
	bf[0], bf[7], bf[8] = true, true, true
	c, ok := claimFromMessage(&pp.Message{Type: pp.Bitfield, Bitfield: bf})
	if !ok {
		t.Fatal("16-bit bitfield rejected")
	}
	// Piece 0 is the high bit of byte 0, as on the wire.
	if want := []byte{0x81, 0x80}; !reflect.DeepEqual(c.bits, want) || c.bitCount != 16 {
		t.Fatalf("packed bits = %x (count %d), want %x (count 16)", c.bits, c.bitCount, want)
	}
	if _, ok := claimFromMessage(&pp.Message{Type: pp.Bitfield, Bitfield: make([]bool, 12)}); ok {
		t.Fatal("bitfield of 12 bits accepted; the library rejects lengths that are not whole bytes")
	}
	if _, ok := claimFromMessage(&pp.Message{Type: pp.Piece}); ok {
		t.Fatal("piece message accepted as an availability claim")
	}
	if c, ok := claimFromMessage(&pp.Message{Type: pp.Have, Index: 1<<32 - 1}); !ok || c.index != 1<<32-1 {
		t.Fatalf("HAVE index = %d (ok %t), want %d", c.index, ok, uint32(1<<32-1))
	}
}

func TestClaimCopiesMessageData(t *testing.T) {
	msg := bitfieldMsg(8, 0, 5)
	c := mustClaim(t, msg)
	// The library reuses its message buffers, so the claim must not alias them.
	msg.Bitfield[0] = false
	msg.Bitfield[5] = false
	if want := []byte{0x84}; !reflect.DeepEqual(c.bits, want) {
		t.Fatalf("claim bits = %x after the source changed, want %x", c.bits, want)
	}
}

func TestBitfieldReplacesClaimsAndIgnoresSpareBits(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p := &fakePeer{t: tor}
	addFakeMaster(a, p)
	sendMetadata(a, tor, 10)
	// Length 16 leaves six spare bits. Bits 12 and 15 are past the ten pieces and are ignored.
	sendMessage(t, a, p, bitfieldMsg(16, 0, 3, 9, 12, 15))
	flushAvailability(t, a)
	snap := a.Snapshot(tor)
	requireCounts(t, snap, referenceCounts(10, referenceSet(10, []pp.Message{bitfieldMsg(16, 0, 3, 9)})))

	// A second bitfield replaces the first, so piece 0 and piece 9 are released.
	sendMessage(t, a, p, bitfieldMsg(16, 3))
	flushAvailability(t, a)
	snap = a.Snapshot(tor)
	requireCounts(t, snap, referenceCounts(10, referenceSet(10, []pp.Message{bitfieldMsg(16, 3)})))
	requireMasterSets(t, snap, referenceSet(10, []pp.Message{bitfieldMsg(16, 3)}))

	// A full bitfield with spare bits set holds every piece, so the master is complete.
	full := make([]bool, 16)
	for i := range full {
		full[i] = true
	}
	q := &fakePeer{t: tor}
	addFakeMaster(a, q)
	sendMessage(t, a, q, pp.Message{Type: pp.Bitfield, Bitfield: full})
	flushAvailability(t, a)
	if snap := a.Snapshot(tor); !snap.Masters[1].HasAll {
		t.Fatal("a full bitfield with spare bits set is not reported as HasAll")
	}
}

func TestHaveUpdatesAndDuplicates(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p1, p2 := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, p1)
	addFakeMaster(a, p2)
	sendMetadata(a, tor, 8)
	for _, msg := range []pp.Message{haveMsg(2), haveMsg(2), haveMsg(8), haveMsg(1 << 31)} {
		sendMessage(t, a, p1, msg)
	}
	sendMessage(t, a, p2, haveMsg(2))
	sendMessage(t, a, p1, haveMsg(2)) // a duplicate after the first copy
	flushAvailability(t, a)

	snap := a.Snapshot(tor)
	p1Set := referenceSet(8, []pp.Message{haveMsg(2)})
	p2Set := referenceSet(8, []pp.Message{haveMsg(2)})
	requireCounts(t, snap, referenceCounts(8, p1Set, p2Set))
	requireMasterSets(t, snap, p1Set, p2Set)
	if snap.Masters[0].HasAll || snap.Masters[1].HasAll {
		t.Fatal("a master with one piece reported HasAll")
	}
}

func TestHaveAllHaveNoneAndReplacement(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p1, p2 := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, p1)
	addFakeMaster(a, p2)
	sendMetadata(a, tor, 5)

	sendMessage(t, a, p1, haveAllMsg())
	sendMessage(t, a, p1, haveMsg(3)) // already held after HAVE_ALL: no change
	sendMessage(t, a, p1, haveAllMsg())
	sendMessage(t, a, p2, haveAllMsg())
	flushAvailability(t, a)
	all := referenceSet(5, []pp.Message{haveAllMsg()})
	requireCounts(t, a.Snapshot(tor), referenceCounts(5, all, all))
	if snap := a.Snapshot(tor); !snap.Masters[0].HasAll || !snap.Masters[1].HasAll {
		t.Fatalf("HAVE_ALL masters not reported as HasAll: %+v", snap.Masters)
	}

	sendMessage(t, a, p1, haveNoneMsg())
	sendMessage(t, a, p1, haveNoneMsg()) // repeated HAVE_NONE: no change
	flushAvailability(t, a)
	none := referenceSet(5, []pp.Message{haveNoneMsg()})
	requireCounts(t, a.Snapshot(tor), referenceCounts(5, none, all))
	if snap := a.Snapshot(tor); snap.Masters[0].HasAll {
		t.Fatal("master after HAVE_NONE reported HasAll")
	}

	// A bitfield replaces HAVE_ALL.
	sendMessage(t, a, p2, bitfieldMsg(8, 1))
	flushAvailability(t, a)
	one := referenceSet(5, []pp.Message{bitfieldMsg(8, 1)})
	requireCounts(t, a.Snapshot(tor), referenceCounts(5, none, one))
	requireMasterSets(t, a.Snapshot(tor), none, one)

	// Back to all pieces, once.
	sendMessage(t, a, p2, haveAllMsg())
	flushAvailability(t, a)
	requireCounts(t, a.Snapshot(tor), referenceCounts(5, none, all))
}

func TestPreMetadataClaimsNormalizeWhenMetadataArrives(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p1, p2, p3 := &fakePeer{t: tor}, &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, p1)
	addFakeMaster(a, p2)
	addFakeMaster(a, p3)

	// Before metadata, p1's claims are applied in wire order: HAVE_ALL, then a bitfield that replaces it
	// (spare bits 6 and 9 included), then HAVE 3 twice, then HAVE 7, which is past the five pieces.
	sendMessage(t, a, p1, haveAllMsg())
	p1Bits := bitfieldMsg(16, 0, 2, 6, 9)
	sendMessage(t, a, p1, p1Bits)
	sendMessage(t, a, p1, haveMsg(3))
	sendMessage(t, a, p1, haveMsg(3))
	sendMessage(t, a, p1, haveMsg(7))
	sendMessage(t, a, p2, bitfieldMsg(8, 4))
	sendMessage(t, a, p2, haveMsg(9))
	sendMessage(t, a, p3, haveAllMsg())
	flushAvailability(t, a)

	pre := a.Snapshot(tor)
	if pre.MetadataKnown || pre.PieceMasters != nil {
		t.Fatalf("before metadata: MetadataKnown=%t PieceMasters=%v, want unknown and nil", pre.MetadataKnown, pre.PieceMasters)
	}
	if len(pre.Masters) != 3 || pre.Masters[2].HasAll != true || pre.Masters[0].HasAll {
		t.Fatalf("before metadata: masters %+v; want three, with only the third HasAll", pre.Masters)
	}
	if pre.Masters[0].Pieces != nil {
		t.Fatal("before metadata: Pieces must be nil")
	}

	sendMetadata(a, tor, 5)
	flushAvailability(t, a)
	// p1 holds {0,2,3}: spare bits 6 and 9 and HAVE 7 are dropped. p2 holds {4}. p3 holds everything.
	p1Set := referenceSet(5, []pp.Message{haveAllMsg(), p1Bits, haveMsg(3), haveMsg(3), haveMsg(7)})
	p2Set := referenceSet(5, []pp.Message{bitfieldMsg(8, 4), haveMsg(9)})
	p3Set := referenceSet(5, []pp.Message{haveAllMsg()})
	snap := a.Snapshot(tor)
	requireCounts(t, snap, referenceCounts(5, p1Set, p2Set, p3Set))
	requireMasterSets(t, snap, p1Set, p2Set, p3Set)
	if !snap.Masters[2].HasAll || snap.Masters[0].HasAll {
		t.Fatalf("after metadata: HasAll flags wrong: %+v", snap.Masters)
	}

	// A second metadata notification changes nothing, and a HAVE past the piece count stays ignored.
	sendMetadata(a, tor, 5)
	sendMessage(t, a, p2, haveMsg(7))
	flushAvailability(t, a)
	requireCounts(t, a.Snapshot(tor), referenceCounts(5, p1Set, p2Set, p3Set))
}

func TestDisconnectRemovesClaimsAndReconnectStartsFresh(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	old, other := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, old)
	addFakeMaster(a, other)
	sendMetadata(a, tor, 4)
	sendMessage(t, a, old, haveAllMsg())
	sendMessage(t, a, other, bitfieldMsg(8, 1))
	flushAvailability(t, a)
	before := a.Snapshot(tor)
	requireCounts(t, before, referenceCounts(4, referenceSet(4, []pp.Message{haveAllMsg()}), referenceSet(4, []pp.Message{bitfieldMsg(8, 1)})))

	// The old connection closes: its claims are gone, and its later messages are ignored.
	a.push(availabilityEvent{kind: eventPeerClosed, peer: old})
	sendMessage(t, a, old, haveMsg(0))
	flushAvailability(t, a)
	after := a.Snapshot(tor)
	requireCounts(t, after, referenceCounts(4, referenceSet(4, []pp.Message{bitfieldMsg(8, 1)})))
	if len(after.Masters) != 1 {
		t.Fatalf("after disconnect: %d masters, want 1", len(after.Masters))
	}

	// A reconnect is a new connection with no claims until it sends some, and the counts do not change.
	fresh := &fakePeer{t: tor}
	addFakeMaster(a, fresh)
	flushAvailability(t, a)
	reconnected := a.Snapshot(tor)
	requireCounts(t, reconnected, referenceCounts(4, referenceSet(4, []pp.Message{bitfieldMsg(8, 1)})))
	requireMasterSets(t, reconnected, referenceSet(4, []pp.Message{bitfieldMsg(8, 1)}), make([]bool, 4))
	if got := reconnected.Masters[len(reconnected.Masters)-1].Connection; got <= before.Masters[1].Connection {
		t.Fatalf("reconnect kept connection id %d, want a new one", got)
	}
}

// TestNonMasterMessagesAreNotQueued checks the callbacks' class filter. A swarm or unclassified connection must
// not add anything to the queue, so it cannot use the queue budget or be disconnected by it.
func TestNonMasterMessagesAreNotQueued(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	// A zero PeerConn has no class, so it is not a master.
	pc := &torrent.PeerConn{}
	msg := haveMsg(1)
	a.smu.Lock()
	a.onPeerConnAdded(pc)
	a.onReadMessage(pc, &msg)
	a.onPeerClosed(pc)
	a.qmu.Lock()
	queued, bytes := len(a.queue), a.queuedBytes
	a.qmu.Unlock()
	a.smu.Unlock()
	if queued != 0 || bytes != 0 {
		t.Fatalf("non-master callbacks queued %d events (%d claim bytes), want none", queued, bytes)
	}
}

func TestTorrentCloseDropsItsMasters(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p := &fakePeer{t: tor}
	addFakeMaster(a, p)
	sendMetadata(a, tor, 4)
	sendMessage(t, a, p, haveAllMsg())
	a.push(availabilityEvent{kind: eventTorrentClosed, torrent: tor})
	flushAvailability(t, a)
	if snap := a.Snapshot(tor); snap.MetadataKnown || len(snap.Masters) != 0 || snap.PieceMasters != nil {
		t.Fatalf("after torrent close: %+v, want empty", snap)
	}
	// Events for the closed torrent's connection are ignored, and its close does nothing.
	sendMessage(t, a, p, haveMsg(1))
	a.push(availabilityEvent{kind: eventPeerClosed, peer: p})
	flushAvailability(t, a)
	if snap := a.Snapshot(tor); len(snap.Masters) != 0 {
		t.Fatalf("claims after torrent close revived masters: %+v", snap.Masters)
	}
}

func TestSnapshotIsACopy(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p := &fakePeer{t: tor}
	addFakeMaster(a, p)
	sendMetadata(a, tor, 4)
	sendMessage(t, a, p, haveMsg(1))
	flushAvailability(t, a)

	snap := a.Snapshot(tor)
	snap.PieceMasters[1] = 99
	snap.Masters[0].Pieces[1] = false
	snap.Masters[0].Pieces[0] = true
	requireCounts(t, a.Snapshot(tor), referenceCounts(4, referenceSet(4, []pp.Message{haveMsg(1)})))
	requireMasterSets(t, a.Snapshot(tor), referenceSet(4, []pp.Message{haveMsg(1)}))
}

func TestCallbacksDoNotWaitForStateLock(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	p := &fakePeer{t: newFakeTorrent()}

	// Holding the state lock stands in for a state update in progress. Callbacks must still return.
	a.smu.Lock()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		addFakeMaster(a, p)
		for i := 0; i < 100; i++ {
			c, _ := claimFromMessage(&pp.Message{Type: pp.Have, Index: pp.Integer(i % 8)})
			a.pushClaim(p, c)
		}
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		a.smu.Unlock()
		t.Fatal("callbacks waited for the state lock")
	}
	a.smu.Unlock()
}

// holdApply holds the state lock, so the run goroutine cannot apply the queue. The returned release is idempotent,
// and cleanup releases the lock too, so a failing assertion cannot leave the run goroutine stuck.
func holdApply(t *testing.T, a *availabilityTracker) func() {
	t.Helper()
	a.smu.Lock()
	var once sync.Once
	release := func() { once.Do(a.smu.Unlock) }
	t.Cleanup(release)
	return release
}

// waitDone fails unless done is closed within the test's wait.
func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// requireNotDone fails if done is already closed. It is a check on a state that must hold while the test holds smu.
func requireNotDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s returned while the queue was held", what)
	default:
	}
}

// TestFloodDisconnectsOnlyTheFloodingMaster fills the whole budget with one master's claims, so the calm master's
// claim finds the budget full. The calm master is well under its own quota, so it waits for the queue to drain
// instead of being disconnected. The flooder's next claim is over its quota, so only the flooder is disconnected.
func TestFloodDisconnectsOnlyTheFloodingMaster(t *testing.T) {
	tor := newFakeTorrent()
	const unit = claimOverhead
	a := newAvailabilityTrackerWithLimits(3*unit, 3*unit)
	t.Cleanup(a.Close)
	flood, calm := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, flood)
	addFakeMaster(a, calm)
	sendMetadata(a, tor, 8)
	flushAvailability(t, a)

	// Holding smu keeps the run goroutine from applying the queue, so the queued cost stays counted.
	release := holdApply(t, a)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, flood, haveMsg(i))
	}
	calmClaim := mustClaim(t, haveMsg(0))
	calmDone := make(chan struct{})
	go func() {
		a.pushClaim(calm, calmClaim)
		close(calmDone)
	}()
	time.Sleep(20 * time.Millisecond) // lets the calm callback reach its wait
	requireNotDone(t, calmDone, "the calm claim")
	sendMessage(t, a, flood, haveMsg(3)) // over the flood's quota: overflow, no wait
	release()

	waitDone(t, calmDone, "the calm claim to be queued once the queue drains")
	waitFor(t, "the flooding master to be disconnected", func() bool { return flood.closes.Load() == 1 })
	flushAvailability(t, a)
	if got := calm.closes.Load(); got != 0 {
		t.Fatalf("calm master closed %d times, want 0", got)
	}
	snap := a.Snapshot(tor)
	requireCounts(t, snap, referenceCounts(8, referenceSet(8, []pp.Message{haveMsg(0)})))
	if len(snap.Masters) != 1 {
		t.Fatalf("%d masters after overflow, want only the calm one", len(snap.Masters))
	}

	// Claims from the disconnected master change nothing, and the calm master keeps working.
	sendMessage(t, a, flood, haveMsg(6))
	sendMessage(t, a, calm, haveMsg(5))
	flushAvailability(t, a)
	if got := flood.closes.Load(); got != 1 {
		t.Fatalf("flooding master closed %d times, want 1", got)
	}
	requireCounts(t, a.Snapshot(tor), referenceCounts(8, referenceSet(8, []pp.Message{haveMsg(0), haveMsg(5)})))
}

// TestFullBudgetWithinQuotaWaitsWithoutDisconnect fills the budget with two masters, each under its quota. A third
// master must wait, and none of the three is disconnected.
func TestFullBudgetWithinQuotaWaitsWithoutDisconnect(t *testing.T) {
	tor := newFakeTorrent()
	const unit = claimOverhead
	a := newAvailabilityTrackerWithLimits(4*unit, 3*unit)
	t.Cleanup(a.Close)
	m1, m2, calm := &fakePeer{t: tor}, &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, m1)
	addFakeMaster(a, m2)
	addFakeMaster(a, calm)
	sendMetadata(a, tor, 8)
	flushAvailability(t, a)

	release := holdApply(t, a)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, m1, haveMsg(i))
	}
	sendMessage(t, a, m2, haveMsg(3))
	calmClaim := mustClaim(t, haveMsg(4))
	calmDone := make(chan struct{})
	go func() {
		a.pushClaim(calm, calmClaim)
		close(calmDone)
	}()
	time.Sleep(20 * time.Millisecond)
	requireNotDone(t, calmDone, "the third master's claim")
	release()

	waitDone(t, calmDone, "the third master's claim to be queued")
	flushAvailability(t, a)
	for name, p := range map[string]*fakePeer{"m1": m1, "m2": m2, "calm": calm} {
		if got := p.closes.Load(); got != 0 {
			t.Fatalf("%s closed %d times, want 0: a master under its quota is never disconnected", name, got)
		}
	}
	sets := [][]bool{
		referenceSet(8, []pp.Message{haveMsg(0), haveMsg(1), haveMsg(2)}),
		referenceSet(8, []pp.Message{haveMsg(3)}),
		referenceSet(8, []pp.Message{haveMsg(4)}),
	}
	requireCounts(t, a.Snapshot(tor), referenceCounts(8, sets...))
	requireMasterSets(t, a.Snapshot(tor), sets...)
}

// TestDisconnectCloseDoesNotStallTheQueue checks that the run goroutine never waits for a library Close. The
// flooder's Close is held shut, and the calm claim queued behind the overflow must still be applied.
func TestDisconnectCloseDoesNotStallTheQueue(t *testing.T) {
	tor := newFakeTorrent()
	const unit = claimOverhead
	a := newAvailabilityTrackerWithLimits(3*unit, 3*unit)
	t.Cleanup(a.Close)
	gate := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(gate) }) }
	t.Cleanup(releaseGate) // runs before a.Close, so the held Close can return and a.Close can finish
	flood := &fakePeer{t: tor, closeGate: gate}
	calm := &fakePeer{t: tor}
	addFakeMaster(a, flood)
	addFakeMaster(a, calm)
	sendMetadata(a, tor, 8)
	flushAvailability(t, a)

	release := holdApply(t, a)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, flood, haveMsg(i))
	}
	calmClaim := mustClaim(t, haveMsg(0))
	calmDone := make(chan struct{})
	go func() {
		a.pushClaim(calm, calmClaim)
		close(calmDone)
	}()
	time.Sleep(20 * time.Millisecond)
	sendMessage(t, a, flood, haveMsg(3))
	release()

	waitDone(t, calmDone, "the calm claim to be queued")
	waitFor(t, "the flooder's Close to start", func() bool { return flood.closes.Load() == 1 })
	// The Close is still held. The queue must keep moving regardless.
	flushAvailability(t, a)
	requireCounts(t, a.Snapshot(tor), referenceCounts(8, referenceSet(8, []pp.Message{haveMsg(0)})))
	releaseGate()
}

// TestCloseWakesCallbacksWaitingForRoom checks that shutdown releases a callback waiting for queue room, even
// while the run goroutine is stuck. Close waits for that goroutine, so the callback must not depend on it.
func TestCloseWakesCallbacksWaitingForRoom(t *testing.T) {
	tor := newFakeTorrent()
	const unit = claimOverhead
	a := newAvailabilityTrackerWithLimits(3*unit, 3*unit)
	flood, calm := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, flood)
	addFakeMaster(a, calm)
	sendMetadata(a, tor, 8)
	flushAvailability(t, a)

	release := holdApply(t, a)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, flood, haveMsg(i))
	}
	calmClaim := mustClaim(t, haveMsg(0))
	calmDone := make(chan struct{})
	go func() {
		a.pushClaim(calm, calmClaim)
		close(calmDone)
	}()
	time.Sleep(20 * time.Millisecond)
	closeDone := make(chan struct{})
	go func() {
		a.Close()
		close(closeDone)
	}()
	waitDone(t, calmDone, "the waiting callback to return on Close")
	release()
	waitDone(t, closeDone, "Close to return once the run goroutine resumes")
	if got := calm.closes.Load(); got != 0 {
		t.Fatalf("shutdown disconnected a master: %d closes", got)
	}
}

// TestClaimChargeCoversQueueStorage checks that the charge for each claim covers the queue's storage for it. The
// queue is a slice that grows by append, so its backing array can hold spare events. The charge must cover them.
func TestClaimChargeCoversQueueStorage(t *testing.T) {
	const eventBytes = int(unsafe.Sizeof(availabilityEvent{}))
	if claimOverhead < 3*eventBytes {
		t.Fatalf("claimOverhead = %d, want at least three %d-byte events", claimOverhead, eventBytes)
	}
	p := &fakePeer{}
	for n := 1; n <= 600; n++ {
		a := newUnstartedAvailabilityTracker(n*claimOverhead, n*claimOverhead)
		for i := 0; i < n; i++ {
			a.pushClaim(p, peerClaim{typ: pp.Have, index: uint32(i)})
		}
		charged := a.queuedBytes
		storage := cap(a.queue) * eventBytes
		if len(a.queue) != n || charged != n*claimOverhead {
			t.Fatalf("n=%d: %d events queued, %d bytes charged; want %d and %d", n, len(a.queue), charged, n, n*claimOverhead)
		}
		if storage > charged {
			t.Fatalf("n=%d: queue storage %d bytes exceeds the %d bytes charged", n, storage, charged)
		}
	}

	// A payload adds its length to the charge, so a bitfield's bytes count against the budget too.
	a := newUnstartedAvailabilityTracker(claimOverhead+64, claimOverhead+64)
	a.pushClaim(p, peerClaim{typ: pp.Bitfield, bits: make([]byte, 64), bitCount: 512})
	if a.queuedBytes != claimOverhead+64 {
		t.Fatalf("bitfield charged %d bytes, want %d", a.queuedBytes, claimOverhead+64)
	}
}

// TestPeerQuotaHoldsTheLargestPreMetadataClaim checks that the quota never rejects a claim the pre-metadata policy
// accepts. That largest claim is a logical bound of the policy, and the wire's decoder cap is far smaller.
func TestPeerQuotaHoldsTheLargestPreMetadataClaim(t *testing.T) {
	if largest := unknownPieceLimit/8 + claimOverhead; peerClaimQuotaBytes < largest {
		t.Fatalf("peer quota %d bytes cannot hold the largest pre-metadata bitfield (%d bytes)", peerClaimQuotaBytes, largest)
	}
	if peerClaimQuotaBytes > claimQueueBytes {
		t.Fatal("peer quota exceeds the global budget")
	}
}

// TestPreMetadataHaveBeyondLimitDisconnectsMaster checks the pre-metadata policy. A HAVE the tracker cannot keep
// disconnects its master, and the master's claims leave the state at once. The other master is unaffected. After
// metadata the same index is past the piece count, so it is ignored, not a disconnect.
func TestPreMetadataHaveBeyondLimitDisconnectsMaster(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	over, other := &fakePeer{t: tor}, &fakePeer{t: tor}
	addFakeMaster(a, over)
	addFakeMaster(a, other)
	sendMessage(t, a, over, haveMsg(3))
	sendMessage(t, a, other, bitfieldMsg(8, 1))
	sendMessage(t, a, over, haveMsg(unknownPieceLimit))
	flushAvailability(t, a)

	waitFor(t, "the master with an unrepresentable HAVE to be disconnected", func() bool { return over.closes.Load() == 1 })
	snap := a.Snapshot(tor)
	if snap.MetadataKnown || snap.PieceMasters != nil {
		t.Fatalf("before metadata: MetadataKnown=%t PieceMasters=%v", snap.MetadataKnown, snap.PieceMasters)
	}
	if len(snap.Masters) != 1 || snap.Masters[0].Connection != 2 {
		t.Fatalf("after disconnect: masters %+v, want only the other master", snap.Masters)
	}
	// The disconnected master's later claims are dropped, not queued into a new state.
	sendMessage(t, a, over, haveMsg(0))
	flushAvailability(t, a)
	if got := over.closes.Load(); got != 1 {
		t.Fatalf("disconnected master closed %d times, want 1", got)
	}

	// Metadata normalizes what is left. A reconnect after metadata starts with no claims.
	sendMetadata(a, tor, 8)
	fresh := &fakePeer{t: tor}
	addFakeMaster(a, fresh)
	sendMessage(t, a, fresh, haveMsg(unknownPieceLimit))
	flushAvailability(t, a)
	if got := fresh.closes.Load(); got != 0 {
		t.Fatalf("after metadata, a HAVE past the piece count disconnected its master (%d closes)", got)
	}
	requireCounts(t, a.Snapshot(tor), referenceCounts(8, referenceSet(8, []pp.Message{bitfieldMsg(8, 1)}), make([]bool, 8)))
}

// TestPreMetadataBitfieldPastLimitPolicy checks the bitfield half of the pre-metadata policy. A set bit at or past
// unknownPieceLimit disconnects the master. Zero bits past the limit are not claims, so they are dropped and the
// master stays. A bit just below the limit is kept.
func TestPreMetadataBitfieldPastLimitPolicy(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	setPast := &fakePeer{t: tor}
	zeroPast := &fakePeer{t: tor}
	addFakeMaster(a, setPast)
	addFakeMaster(a, zeroPast)

	limitBytes := unknownPieceLimit / 8
	// A bit at the limit: the last byte of the limit's span is zero, and the next byte has bit 0 set.
	overBits := make([]byte, limitBytes+1)
	overBits[limitBytes] = 0x80
	a.pushClaim(setPast, peerClaim{typ: pp.Bitfield, bits: overBits, bitCount: unknownPieceLimit + 8})

	// Zero bits past the limit, with piece 3 set and the last bit below the limit set too.
	zeroBits := make([]byte, limitBytes+1)
	zeroBits[0] = 0x10
	zeroBits[limitBytes-1] = 0x01
	a.pushClaim(zeroPast, peerClaim{typ: pp.Bitfield, bits: zeroBits, bitCount: unknownPieceLimit + 8})
	flushAvailability(t, a)

	waitFor(t, "the master with a set bit past the limit to be disconnected", func() bool { return setPast.closes.Load() == 1 })
	if got := zeroPast.closes.Load(); got != 0 {
		t.Fatalf("master with only zero bits past the limit closed %d times, want 0", got)
	}
	snap := a.Snapshot(tor)
	if len(snap.Masters) != 1 || snap.Masters[0].Connection != 2 {
		t.Fatalf("after disconnect: masters %+v, want only the zero-bits master", snap.Masters)
	}

	sendMetadata(a, tor, 8)
	flushAvailability(t, a)
	requireCounts(t, a.Snapshot(tor), referenceCounts(8, referenceSet(8, []pp.Message{bitfieldMsg(8, 3)})))
}

// TestPreMetadataDisconnectIsNotRepeated checks that a disconnected master, whose PeerClosed has not yet arrived,
// does not trigger a second disconnect when it sends more claims.
func TestPreMetadataDisconnectIsNotRepeated(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p := &fakePeer{t: tor}
	addFakeMaster(a, p)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, p, haveMsg(unknownPieceLimit+i))
	}
	flushAvailability(t, a)
	// The close runs on its own goroutine, so wait for it, then give any repeated disconnect time to show.
	waitFor(t, "the master to be closed", func() bool { return p.closes.Load() >= 1 })
	time.Sleep(20 * time.Millisecond)
	flushAvailability(t, a)
	if got := p.closes.Load(); got != 1 {
		t.Fatalf("closed %d times, want exactly 1", got)
	}
	// PeerClosed clears the dropping entry, so a later event for the connection is handled as a closed one.
	a.push(availabilityEvent{kind: eventPeerClosed, peer: p})
	flushAvailability(t, a)
	a.qmu.Lock()
	_, dropping := a.dropping[p]
	a.qmu.Unlock()
	if dropping {
		t.Fatal("PeerClosed left the master's dropping entry behind")
	}
}

func TestInstallKeepsExistingCallbacks(t *testing.T) {
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	cfg := &torrent.ClientConfig{}
	var seen int
	cfg.Callbacks.ReadMessage = func(*torrent.PeerConn, *pp.Message) { seen++ }
	a.install(cfg)

	// A connection with no class (or swarm) is not tracked, but the earlier callback still runs.
	pc := &torrent.PeerConn{}
	cfg.Callbacks.ReadMessage(pc, &pp.Message{Type: pp.Have})
	cfg.Callbacks.ReadMessage(pc, &pp.Message{Type: pp.Bitfield, Bitfield: make([]bool, 8)})
	if seen != 2 {
		t.Fatalf("existing ReadMessage callback ran %d times, want 2", seen)
	}
	for _, cb := range cfg.Callbacks.PeerConnAdded {
		cb(pc)
	}
	for _, cb := range cfg.Callbacks.PeerClosed {
		cb(pc)
	}
	flushAvailability(t, a)
	a.smu.RLock()
	defer a.smu.RUnlock()
	if len(a.peers) != 0 || len(a.torrents) != 0 {
		t.Fatal("a non-master connection changed the tracker state")
	}
}

func TestCloseStopsWatchersAndIgnoresLaterCallbacks(t *testing.T) {
	a := newAvailabilityTracker()
	// Two torrents that never close keep a watcher each. Close must stop them.
	p1 := &fakePeer{t: newFakeTorrent()}
	p2 := &fakePeer{t: newFakeTorrent()}
	addFakeMaster(a, p1)
	addFakeMaster(a, p2)
	flushAvailability(t, a)

	closed := make(chan struct{})
	go func() {
		a.Close()
		a.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not stop the run goroutine and the watchers")
	}

	// Close emptied the state, and callbacks after it change nothing.
	if snap := a.Snapshot(p1.t); len(snap.Masters) != 0 {
		t.Fatalf("state survived Close: %+v", snap)
	}
	sendMessage(t, a, p1, haveMsg(0))
	a.push(availabilityEvent{kind: eventPeerClosed, peer: p1})
	if snap := a.Snapshot(p1.t); len(snap.Masters) != 0 {
		t.Fatalf("callback after Close changed state: %+v", snap)
	}
}

// TestConcurrentCallbackDeliveryMatchesReferenceState runs callbacks from many connections at once, with the
// metadata notification arriving mid-stream, while a reader checks each snapshot for internal consistency.
// Every connection ends in the state the reference model computes, whatever the metadata timing.
func TestConcurrentCallbackDeliveryMatchesReferenceState(t *testing.T) {
	const (
		numPieces = 40
		numPeers  = 8
	)
	a := newAvailabilityTracker()
	t.Cleanup(a.Close)
	tor := newFakeTorrent()

	scripts := make([][]pp.Message, numPeers)
	total := 0
	for i := range scripts {
		scripts[i] = randomClaimScript(rand.New(rand.NewSource(int64(i+1))), numPieces)
		total += len(scripts[i])
	}

	var sent atomic.Int64
	var wg sync.WaitGroup
	for i := range scripts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := &fakePeer{t: tor}
			addFakeMaster(a, p)
			for _, msg := range scripts[i] {
				c, ok := claimFromMessage(&msg)
				if !ok {
					panic("script message is not a claim")
				}
				a.pushClaim(p, c)
				sent.Add(1)
			}
		}(i)
	}

	metadataDone := make(chan struct{})
	go func() {
		defer close(metadataDone)
		for sent.Load() < int64(total/2) {
			time.Sleep(time.Millisecond)
		}
		sendMetadata(a, tor, numPieces)
	}()

	readerStop := make(chan struct{})
	readerDone := make(chan error, 1)
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-readerStop:
				return
			default:
			}
			if err := checkSnapshotConsistent(a.Snapshot(tor)); err != nil {
				readerDone <- err
				return
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()

	wg.Wait()
	<-metadataDone
	flushAvailability(t, a)
	close(readerStop)
	if err := <-readerDone; err != nil {
		t.Fatal(err)
	}

	var sets [][]bool
	for _, script := range scripts {
		sets = append(sets, referenceSet(numPieces, script))
	}
	snap := a.Snapshot(tor)
	requireCounts(t, snap, referenceCounts(numPieces, sets...))
	requireMasterSets(t, snap, sets...)
}

// randomClaimScript returns one connection's messages: a bitfield, some HAVEs, and a HAVE_NONE or HAVE_ALL,
// then a second bitfield and more HAVEs. Indexes and bits run past numPieces, so the bounds are exercised.
func randomClaimScript(rng *rand.Rand, numPieces int) []pp.Message {
	randomBitfield := func() pp.Message {
		bf := make([]bool, 8*(1+rng.Intn(7)))
		for i := range bf {
			bf[i] = rng.Intn(3) == 0
		}
		return pp.Message{Type: pp.Bitfield, Bitfield: bf}
	}
	randomHaves := func(n int) []pp.Message {
		var out []pp.Message
		for i := 0; i < n; i++ {
			out = append(out, haveMsg(rng.Intn(numPieces+8)))
		}
		return out
	}
	msgs := []pp.Message{randomBitfield()}
	msgs = append(msgs, randomHaves(rng.Intn(10))...)
	if rng.Intn(2) == 0 {
		msgs = append(msgs, haveNoneMsg())
	} else {
		msgs = append(msgs, haveAllMsg())
	}
	msgs = append(msgs, randomBitfield())
	msgs = append(msgs, randomHaves(rng.Intn(10))...)
	return msgs
}

// checkSnapshotConsistent reports whether one snapshot agrees with itself: each count equals the number of
// masters that hold the piece.
func checkSnapshotConsistent(snap AvailabilitySnapshot) error {
	if !snap.MetadataKnown {
		return nil
	}
	if len(snap.PieceMasters) != snap.NumPieces {
		return fmt.Errorf("%d counts for %d pieces", len(snap.PieceMasters), snap.NumPieces)
	}
	for p := range snap.PieceMasters {
		held := 0
		for _, m := range snap.Masters {
			if len(m.Pieces) != snap.NumPieces {
				return fmt.Errorf("master %d has %d piece flags, want %d", m.Connection, len(m.Pieces), snap.NumPieces)
			}
			if m.Pieces[p] {
				held++
			}
		}
		if held != snap.PieceMasters[p] {
			return fmt.Errorf("piece %d: count %d but %d masters hold it in the same snapshot", p, snap.PieceMasters[p], held)
		}
	}
	return nil
}

func TestPieceSetTruncateAndForEach(t *testing.T) {
	var s pieceSet
	for _, p := range []int{0, 63, 64, 130} {
		s.add(p)
	}
	var got []int
	s.forEach(func(p int) { got = append(got, p) })
	if want := []int{0, 63, 64, 130}; !reflect.DeepEqual(got, want) {
		t.Fatalf("forEach = %v, want %v", got, want)
	}
	s.truncate(64)
	if s.has(64) || !s.has(63) || s.count() != 2 {
		t.Fatalf("truncate(64): has(64)=%t has(63)=%t count=%d", s.has(64), s.has(63), s.count())
	}
	// Truncating at 65 keeps piece 64, which is below the bound.
	s.add(64)
	s.truncate(65)
	if !s.has(64) || s.count() != 3 {
		t.Fatalf("truncate(65) must keep piece 64: count=%d", s.count())
	}
}

// TestCloseEmptiesStateAndReleasesMaps populates a tracker with two torrents, masters, claims, and a dropping entry,
// then closes it. Afterwards every snapshot is empty and every map and counter is released. A tracker that was
// closed before its run goroutine applied the queue discards the queued cost with it.
func TestCloseEmptiesStateAndReleasesMaps(t *testing.T) {
	a := newAvailabilityTracker()
	tor, pending := newFakeTorrent(), newFakeTorrent()
	p1, p2, p3 := &fakePeer{t: tor}, &fakePeer{t: tor}, &fakePeer{t: pending}
	addFakeMaster(a, p1)
	addFakeMaster(a, p2)
	addFakeMaster(a, p3)
	sendMetadata(a, tor, 8)
	sendMessage(t, a, p1, haveAllMsg())
	sendMessage(t, a, p2, bitfieldMsg(8, 1))
	// p3 is on a torrent without metadata. Its unrepresentable HAVE disconnects it, and no PeerClosed follows, so
	// its dropping entry stays until Close.
	sendMessage(t, a, p3, haveMsg(unknownPieceLimit))
	flushAvailability(t, a)

	a.smu.RLock()
	populated := len(a.torrents) == 2 && len(a.peers) == 2
	a.smu.RUnlock()
	a.qmu.Lock()
	populated = populated && len(a.dropping) == 1
	a.qmu.Unlock()
	if !populated {
		t.Fatal("test setup: tracker does not hold the state it should")
	}

	a.Close()
	if snap := a.Snapshot(tor); snap.MetadataKnown || len(snap.Masters) != 0 || snap.PieceMasters != nil {
		t.Fatalf("after Close: snapshot %+v, want empty", snap)
	}
	if snap := a.Snapshot(pending); len(snap.Masters) != 0 {
		t.Fatalf("after Close: pending torrent has masters %+v", snap.Masters)
	}
	a.smu.RLock()
	if len(a.torrents) != 0 || len(a.peers) != 0 {
		t.Fatalf("after Close: %d torrents and %d peers retained", len(a.torrents), len(a.peers))
	}
	a.smu.RUnlock()
	a.qmu.Lock()
	defer a.qmu.Unlock()
	if len(a.peerBytes) != 0 || len(a.dropping) != 0 || a.queuedBytes != 0 || len(a.queue) != 0 {
		t.Fatalf("after Close: peerBytes=%d dropping=%d queuedBytes=%d queued=%d, want all empty",
			len(a.peerBytes), len(a.dropping), a.queuedBytes, len(a.queue))
	}
}

// TestCloseDiscardsQueuedClaimsAndTheirCost checks the path where events are still queued when Close runs. The
// tracker has no run goroutine here, so nothing applies them: Close must discard them and their cost.
func TestCloseDiscardsQueuedClaimsAndTheirCost(t *testing.T) {
	a := newUnstartedAvailabilityTracker(8*claimOverhead, 8*claimOverhead)
	p := &fakePeer{}
	for i := 0; i < 5; i++ {
		a.pushClaim(p, peerClaim{typ: pp.Have, index: uint32(i)})
	}
	if a.queuedBytes != 5*claimOverhead || len(a.queue) != 5 {
		t.Fatalf("setup: %d bytes, %d queued; want %d and 5", a.queuedBytes, len(a.queue), 5*claimOverhead)
	}
	a.Close()
	a.qmu.Lock()
	defer a.qmu.Unlock()
	if a.queuedBytes != 0 || len(a.queue) != 0 || len(a.peerBytes) != 0 {
		t.Fatalf("after Close: %d bytes, %d queued, %d peers charged; want none", a.queuedBytes, len(a.queue), len(a.peerBytes))
	}
}

// TestLateOverflowForClosedMasterClearsDropping reproduces the race in which a ReadMessage runs after the master's
// PeerClosed has been applied. The late claims overflow the quota, which sets a dropping entry. The master is
// already untracked, so nothing is disconnected, and the overflow must clear the entry itself. Otherwise the entry
// would outlive the master.
func TestLateOverflowForClosedMasterClearsDropping(t *testing.T) {
	const unit = claimOverhead
	a := newAvailabilityTrackerWithLimits(3*unit, 3*unit)
	t.Cleanup(a.Close)
	tor := newFakeTorrent()
	p := &fakePeer{t: tor}
	addFakeMaster(a, p)
	sendMetadata(a, tor, 8)
	a.push(availabilityEvent{kind: eventPeerClosed, peer: p})
	flushAvailability(t, a)
	if a.Snapshot(tor).Masters != nil {
		t.Fatal("setup: closed master is still tracked")
	}

	// Hold the state lock, so the run goroutine cannot release the late claims' cost before the quota is checked.
	release := holdApply(t, a)
	for i := 0; i < 3; i++ {
		sendMessage(t, a, p, haveMsg(i))
	}
	sendMessage(t, a, p, haveMsg(3)) // over quota: sets the dropping entry and queues an overflow
	release()
	flushAvailability(t, a)

	if got := p.closes.Load(); got != 0 {
		t.Fatalf("untracked master closed %d times, want 0", got)
	}
	a.qmu.Lock()
	_, leaked := a.dropping[p]
	a.qmu.Unlock()
	if leaked {
		t.Fatal("overflow for an untracked master left its dropping entry behind")
	}
	// The master is untracked, so later claims change nothing, and nothing else is disconnected.
	sendMessage(t, a, p, haveMsg(5))
	flushAvailability(t, a)
	if got := p.closes.Load(); got != 0 {
		t.Fatalf("untracked master closed %d times after a later claim, want 0", got)
	}
	if snap := a.Snapshot(tor); len(snap.Masters) != 0 {
		t.Fatalf("later claim revived a closed master: %+v", snap.Masters)
	}
}

// TestBarrierAndSyncedSnapshotReturnOnClose proves a queued barrier and synchronized snapshot wait for
// their FIFO position while the tracker runs and return false promptly when the tracker closes instead
// of hanging.
func TestBarrierAndSyncedSnapshotReturnOnClose(t *testing.T) {
	a := newUnstartedAvailabilityTracker(claimQueueBytes, peerClaimQuotaBytes)
	tor := newFakeTorrent()
	barrierResult := make(chan bool, 1)
	snapshotResult := make(chan bool, 1)
	go func() { barrierResult <- a.Barrier() }()
	go func() {
		_, ok := a.SyncedSnapshot(tor)
		snapshotResult <- ok
	}()
	waitFor(t, "queued barrier and snapshot events", func() bool {
		a.qmu.Lock()
		defer a.qmu.Unlock()
		var haveBarrier, haveSnapshot bool
		for _, ev := range a.queue {
			switch ev.kind {
			case eventBarrier:
				haveBarrier = true
			case eventSnapshot:
				haveSnapshot = true
			}
		}
		return haveBarrier && haveSnapshot
	})

	a.Close()
	select {
	case ok := <-barrierResult:
		if ok {
			t.Fatal("Barrier reported success after the tracker closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Barrier hung after the tracker closed")
	}
	select {
	case ok := <-snapshotResult:
		if ok {
			t.Fatal("SyncedSnapshot reported success after the tracker closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SyncedSnapshot hung after the tracker closed")
	}
	if a.Barrier() {
		t.Fatal("Barrier reported success on an already closed tracker")
	}
	if _, ok := a.SyncedSnapshot(tor); ok {
		t.Fatal("SyncedSnapshot reported success on an already closed tracker")
	}
}
