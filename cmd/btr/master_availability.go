package main

import (
	"io"
	"log"
	"math/bits"
	"sort"
	"sync"
	"unsafe"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

// Master piece availability (PLAN.md Step 10).
//
// The tracker records which connected masters have which pieces of each torrent. The library runs its
// callbacks synchronously on connection goroutines, before it applies the message. A callback may hold library
// locks: for a normal message, the Client read lock and the torrent's domain lock; for an exclusive message
// (EXTENDED, PORT, HASHES, HASH_REQUEST), the Client write lock. A callback therefore filters on peer class and
// copies what it needs into a queue owned by the tracker, then returns. The queue mutex qmu is the only lock a
// callback takes, and it is never held while calling into the library.
//
// A callback waits only in one case: the queue's global budget is full and its master is still under its
// own quota. It then waits until the run goroutine has applied queued claims and released their cost. While it
// waits, it keeps the library locks it holds, so the work they guard waits too. The domain lock is shared by
// every torrent in this app, because their storage shares the piece buffer's capacity (piece_buffer.go). So a
// waiting normal-message callback stalls message handling for every torrent, and any work that needs the Client
// read lock or the domain lock waits with it. A waiting exclusive-message callback holds the Client write lock,
// so it stalls all client activity. The run goroutine takes no library lock, so the drain never waits on the
// callback and no lock cycle forms. The wait lasts as long as the run goroutine takes to apply the queue. A
// master that exceeds its own quota is disconnected instead of waiting, so a flood only disconnects the
// flooder. The run goroutine never closes a connection itself; each
// disconnect is closed on its own goroutine, because Close takes library locks that a waiting callback may
// hold. So a waiting callback is always released by the run goroutine's progress or by Close.
//
// One goroutine applies the queue in order to the state, so the order of callbacks for a connection is the
// order of its state changes. A connection's ReadMessage callbacks run on its read loop, so a claim that waits
// also holds back that connection's later reads. The state lock smu is never held across a library call, so
// Snapshot never waits on the library and may be called from anywhere outside a callback. Barrier waits for
// the queue's FIFO point and SyncedSnapshot captures a snapshot at that point, so a caller that must include
// every already-queued event can do so without a library lock; Close wakes both.
//
// Claim rules, as the library applies them (peerconn.go peerSentHave, peerSentBitfield; internal/peer-wire
// state.go). BITFIELD, HAVE_ALL, and HAVE_NONE replace what the peer claimed. A HAVE for a piece the peer
// already has changes nothing. Once the piece count is known, a bitfield's bits past it are ignored, and a
// HAVE at or past it makes the library drop the connection. The tracker ignores that HAVE; the library's
// disconnect then removes the master through PeerClosed. A bitfield whose length is not a whole number of
// bytes is rejected by the library, and the tracker does not queue it.
//
// Before metadata, claims are kept as received, bounded by unknownPieceLimit, and normalized when the
// metadata notification is applied. A claim the tracker cannot keep is a disconnect, not a silent drop, so
// no snapshot reports a master as complete when it is not. The policy, applied in order of the claim:
//  1. Before metadata, a HAVE at or past unknownPieceLimit disconnects its master.
//  2. Before metadata, a BITFIELD with a set bit at or past unknownPieceLimit disconnects its master. Zero
//     bits past the limit are not claims and are dropped without a disconnect.
//  3. A master whose queued claims would exceed peerClaimQuotaBytes is disconnected, and its later claims
//     are dropped until its PeerClosed is applied.
//
// A disconnected master leaves the state at once and is closed. A reconnect is a new connection with no
// claims. State is keyed by connection, so it never carries over.
//
// Only master connections are tracked. Swarm and unknown connections are filtered in the callbacks.

const (
	// unknownPieceLimit bounds the piece indexes kept before metadata. A claim that names a piece at or past it
	// before metadata disconnects its master (see the policy above). It is far beyond the piece count of any
	// torrent the relay buffers. Its bit set costs at most unknownPieceLimit/8 bytes per master.
	unknownPieceLimit = 1 << 24
	// claimQueueBytes bounds the charged cost of the claims queued or being applied, across all masters.
	claimQueueBytes = 8 << 20
	// peerClaimQuotaBytes bounds the charged cost of one master's queued claims. It is half the budget, so one
	// master cannot fill the queue alone. It holds the largest bitfield the pre-metadata policy accepts: one
	// with unknownPieceLimit bits, which is unknownPieceLimit/8 bytes plus overhead. That is a logical bound of
	// the tracker's policy, not a size the wire reaches. The fork's decoder caps a message at 4 times the
	// the chunk size and 16 KiB; with this relay's 16 KiB chunk size, that is 64 KiB. A real bitfield
	// is far smaller than the quota.
	peerClaimQuotaBytes = claimQueueBytes / 2
	// claimOverhead is the charge for each claim besides its payload: three queued events. The queue is a slice that
	// append grows, and the storage behind it can be larger than the events it holds. A single append at most
	// doubles the capacity, and the allocator rounds the array up to a size class (at most 12.5% more). An event has
	// pointers, so an array over 512 bytes also carries an 8-byte header. Together these come to about 2.25 events of
	// storage per event held, so three is a safe charge. TestClaimChargeCoversQueueStorage measures the ratio.
	claimOverhead = 3 * int(unsafe.Sizeof(availabilityEvent{}))
)

// availabilityPeer is the connection identity the tracker keys on. It has the connection's torrent, and Close,
// which the tracker uses to disconnect a master. *torrent.PeerConn satisfies it, and the assertion below keeps
// that true at compile time. Tests use fakes, because a PeerConn's class can only be set inside the library.
type availabilityPeer interface {
	Torrent() *torrent.Torrent
	io.Closer
}

var (
	_ availabilityPeer = (*torrent.PeerConn)(nil)
	_ availabilityPeer = (*torrent.Peer)(nil)
)

// peerClaim is one availability message, copied out of the library's message.
type peerClaim struct {
	typ   pp.MessageType
	index uint32 // Have
	// bits is a Bitfield packed as on the wire: piece 0 is the high bit of byte 0.
	bits     []byte
	bitCount int // Bitfield: the number of decoded bits, a multiple of 8
}

type availabilityEventKind uint8

const (
	eventPeerAdded availabilityEventKind = iota + 1
	eventPeerClosed
	eventClaim
	// eventOverflow replaces a claim that would have exceeded its master's quota. When it is applied, the
	// master is disconnected.
	eventOverflow
	eventMetadata
	eventTorrentClosed
	// eventBarrier is closed when it is reached, after every earlier event has been applied.
	eventBarrier
	// eventSnapshot sends a snapshot of its torrent when it is reached, after every earlier event has been
	// applied and before any later event is applied.
	eventSnapshot
)

// availabilityEvent is one queued callback result. It holds copies only. Its size is the basis of claimOverhead.
type availabilityEvent struct {
	kind      availabilityEventKind
	peer      availabilityPeer
	claim     peerClaim
	cost      int // claims only: the charge held against the budget and the peer's quota
	torrent   *torrent.Torrent
	numPieces int
	barrier   chan struct{}
	snapshot  chan AvailabilitySnapshot
}

// availabilityTracker is the app's master availability state. Create it with newAvailabilityTracker, install
// its callbacks in the client configuration, and Close it when the app shuts down.
type availabilityTracker struct {
	// qmu guards the queue fields. Callbacks take only qmu.
	qmu sync.Mutex
	// space is broadcast when claim cost is released and when the tracker closes. A claim that waits for room
	// waits on it. Waiting releases qmu.
	space       *sync.Cond
	queue       []availabilityEvent
	queuedBytes int                           // claim cost queued or being applied
	peerBytes   map[availabilityPeer]int      // claim cost per master, queued or being applied
	dropping    map[availabilityPeer]struct{} // masters whose later claims are dropped; see the policy
	closed      bool
	budget      int
	quota       int
	// wake has capacity one. A send means the queue is not empty.
	wake chan struct{}

	// smu guards the state. The run goroutine writes it; Snapshot reads it. Lock order: smu, then qmu.
	smu      sync.RWMutex
	torrents map[*torrent.Torrent]*torrentAvailability
	peers    map[availabilityPeer]*masterState
	nextID   uint64

	done      chan struct{}
	closeOnce sync.Once
	// wg counts the run goroutine, the metadata watchers, and the goroutines that close disconnected masters.
	wg sync.WaitGroup

	// onChange, if set, is notified after a batch of state changes has been applied. It runs without
	// locks held and must not block. The scheduler uses it to wake its reconciliation loop.
	onChangeMu sync.RWMutex
	onChange   func()
}

// torrentAvailability is the state of one torrent that has a connected master.
type torrentAvailability struct {
	masters map[availabilityPeer]*masterState
	// known is set when the metadata notification has been applied. numPieces and counts are valid only then.
	known     bool
	numPieces int
	// counts[p] is the number of connected masters that have piece p.
	counts []int
}

// masterState is the claims of one connected master for one torrent.
type masterState struct {
	id    uint64
	entry *torrentAvailability
	// all is set by HAVE_ALL. claims is then nil.
	all    bool
	claims pieceSet
}

// newAvailabilityTracker returns a tracker with the production limits and starts its goroutine.
func newAvailabilityTracker() *availabilityTracker {
	return newAvailabilityTrackerWithLimits(claimQueueBytes, peerClaimQuotaBytes)
}

// newAvailabilityTrackerWithLimits returns a tracker whose queued claims may cost budget bytes in all, and
// quota bytes per master. quota must hold at least one claim and must not exceed budget.
func newAvailabilityTrackerWithLimits(budget, quota int) *availabilityTracker {
	a := newUnstartedAvailabilityTracker(budget, quota)
	a.wg.Add(1)
	go a.run()
	return a
}

// newUnstartedAvailabilityTracker returns a tracker with no run goroutine. Only the queue works, so tests can
// inspect its accounting without the state changing underneath them.
func newUnstartedAvailabilityTracker(budget, quota int) *availabilityTracker {
	if quota < claimOverhead || quota > budget {
		panic("master availability: quota must hold a claim and must not exceed the budget")
	}
	a := &availabilityTracker{
		peerBytes: make(map[availabilityPeer]int),
		dropping:  make(map[availabilityPeer]struct{}),
		budget:    budget,
		quota:     quota,
		wake:      make(chan struct{}, 1),
		torrents:  make(map[*torrent.Torrent]*torrentAvailability),
		peers:     make(map[availabilityPeer]*masterState),
		done:      make(chan struct{}),
	}
	a.space = sync.NewCond(&a.qmu)
	return a
}

// setOnChange installs a callback that runs after each applied batch. It runs without locks held and
// must not block.
func (a *availabilityTracker) setOnChange(f func()) {
	a.onChangeMu.Lock()
	a.onChange = f
	a.onChangeMu.Unlock()
}

func (a *availabilityTracker) notifyChange() {
	a.onChangeMu.RLock()
	f := a.onChange
	a.onChangeMu.RUnlock()
	if f != nil {
		f()
	}
}

// install adds the tracker's callbacks to cfg. The ReadMessage callback already in cfg, such as the wire-debug
// logger, runs first and is unchanged.
func (a *availabilityTracker) install(cfg *torrent.ClientConfig) {
	cfg.Callbacks.PeerConnAdded = append(cfg.Callbacks.PeerConnAdded, a.onPeerConnAdded)
	cfg.Callbacks.PeerClosed = append(cfg.Callbacks.PeerClosed, a.onPeerClosed)
	previous := cfg.Callbacks.ReadMessage
	cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
		if previous != nil {
			previous(pc, msg)
		}
		a.onReadMessage(pc, msg)
	}
}

// onPeerConnAdded runs after a connection joins its torrent and before any of its messages are read.
func (a *availabilityTracker) onPeerConnAdded(pc *torrent.PeerConn) {
	if pc.PeerClass() != peerClassMaster {
		return
	}
	a.push(availabilityEvent{kind: eventPeerAdded, peer: pc})
}

// onPeerClosed runs when a connection closes, possibly on another goroutine.
func (a *availabilityTracker) onPeerClosed(pc *torrent.Peer) {
	if pc.PeerClass() != peerClassMaster {
		return
	}
	a.push(availabilityEvent{kind: eventPeerClosed, peer: pc})
}

// onReadMessage runs before the library applies msg. Only availability messages from masters are copied. It
// may wait for queue room; see the package comment.
func (a *availabilityTracker) onReadMessage(pc *torrent.PeerConn, msg *pp.Message) {
	if msg.Keepalive || pc.PeerClass() != peerClassMaster {
		return
	}
	claim, ok := claimFromMessage(msg)
	if !ok {
		return
	}
	a.pushClaim(pc, claim)
}

// claimFromMessage copies an availability message. It returns false for other messages, and for a Bitfield
// whose length is not a whole number of bytes, which the library rejects.
func claimFromMessage(msg *pp.Message) (peerClaim, bool) {
	switch msg.Type {
	case pp.Bitfield:
		if len(msg.Bitfield)%8 != 0 {
			return peerClaim{}, false
		}
		return peerClaim{typ: pp.Bitfield, bits: packBitfield(msg.Bitfield), bitCount: len(msg.Bitfield)}, true
	case pp.Have:
		return peerClaim{typ: pp.Have, index: uint32(msg.Index)}, true
	case pp.HaveAll, pp.HaveNone:
		return peerClaim{typ: msg.Type}, true
	}
	return peerClaim{}, false
}

// packBitfield copies a decoded bitfield into wire form: piece 0 is the high bit of byte 0.
func packBitfield(bf []bool) []byte {
	packed := make([]byte, len(bf)/8)
	for i, have := range bf {
		if have {
			packed[i/8] |= 0x80 >> (i % 8)
		}
	}
	return packed
}

// push queues a non-claim event. These events are not charged against the budget. Each connection has one add
// and one close, and the close frees its state, so they cannot grow without bound. Barriers and synchronized
// snapshots are added only by callers that wait for them.
func (a *availabilityTracker) push(ev availabilityEvent) {
	a.qmu.Lock()
	defer a.qmu.Unlock()
	a.enqueueLocked(ev)
}

// pushClaim queues a claim from peer. It is the only queueing path that waits, and it waits only while the
// global budget is full and peer is under its quota. A claim that would take peer over its quota is replaced
// by an overflow event, and peer's later claims are dropped until its PeerClosed is applied. Those checks
// come before the wait, so an over-quota master is never made to wait.
func (a *availabilityTracker) pushClaim(peer availabilityPeer, c peerClaim) {
	cost := claimOverhead + len(c.bits)
	a.qmu.Lock()
	defer a.qmu.Unlock()
	for {
		if a.closed {
			return
		}
		if _, dropped := a.dropping[peer]; dropped {
			return
		}
		if a.peerBytes[peer]+cost > a.quota {
			a.dropping[peer] = struct{}{}
			a.enqueueLocked(availabilityEvent{kind: eventOverflow, peer: peer})
			return
		}
		if a.queuedBytes+cost <= a.budget {
			break
		}
		// The budget is full, and the run goroutine releases it after applying the queue. The wait releases qmu.
		// The caller's library locks stay held until the drain. Message handling for every torrent waits, and for an
		// exclusive message the whole client waits. The wait takes no library lock, and the run goroutine takes none,
		// so the drain cannot wait on those locks.
		a.space.Wait()
	}
	a.queuedBytes += cost
	a.peerBytes[peer] += cost
	a.enqueueLocked(availabilityEvent{kind: eventClaim, peer: peer, claim: c, cost: cost})
}

// enqueueLocked appends ev and wakes the run goroutine. The caller holds qmu.
func (a *availabilityTracker) enqueueLocked(ev availabilityEvent) {
	if a.closed {
		return
	}
	a.queue = append(a.queue, ev)
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// take blocks until events are queued or the tracker closes. It returns the queued events. Their cost stays
// counted against the budget until release is called after they are applied.
func (a *availabilityTracker) take() ([]availabilityEvent, bool) {
	select {
	case <-a.wake:
	case <-a.done:
		return nil, false
	}
	a.qmu.Lock()
	defer a.qmu.Unlock()
	batch := a.queue
	a.queue = nil
	return batch, true
}

// release returns the cost of the claims in an applied batch and wakes the callbacks waiting for room.
func (a *availabilityTracker) release(batch []availabilityEvent) {
	a.qmu.Lock()
	defer a.qmu.Unlock()
	for _, ev := range batch {
		if ev.kind != eventClaim {
			continue
		}
		a.queuedBytes -= ev.cost
		if left := a.peerBytes[ev.peer] - ev.cost; left > 0 {
			a.peerBytes[ev.peer] = left
		} else {
			delete(a.peerBytes, ev.peer)
		}
	}
	a.space.Broadcast()
}

// run applies queued events in order until the tracker closes. It takes no library lock. Each disconnect is
// closed on its own goroutine, after the batch's cost has been released.
func (a *availabilityTracker) run() {
	defer a.wg.Done()
	for {
		batch, ok := a.take()
		if !ok {
			return
		}
		var disconnect []availabilityPeer
		a.smu.Lock()
		for _, ev := range batch {
			a.apply(ev, &disconnect)
		}
		a.smu.Unlock()
		a.release(batch)
		a.notifyChange()
		for _, peer := range disconnect {
			a.wg.Add(1)
			go a.closePeer(peer)
		}
	}
}

// closePeer closes a master the tracker disconnected. Close takes library locks, and the callback that queued
// the claim may still hold them while it waits for room. So Close must not run on the run goroutine.
func (a *availabilityTracker) closePeer(peer availabilityPeer) {
	defer a.wg.Done()
	_ = peer.Close()
}

// apply applies one event. The caller holds smu. A master to disconnect is appended to disconnect.
func (a *availabilityTracker) apply(ev availabilityEvent, disconnect *[]availabilityPeer) {
	switch ev.kind {
	case eventPeerAdded:
		a.addMaster(ev.peer)
	case eventPeerClosed:
		a.removeMaster(ev.peer)
		a.qmu.Lock()
		delete(a.dropping, ev.peer)
		a.qmu.Unlock()
	case eventClaim:
		a.applyClaim(ev.peer, ev.claim, disconnect)
	case eventOverflow:
		if _, tracked := a.peers[ev.peer]; tracked {
			a.disconnect(ev.peer, "claim quota exceeded", disconnect)
			return
		}
		// The master is already untracked, so there is nothing to disconnect. The overflow set its dropping entry
		// when the claim was pushed. Clearing it here stops that entry from outliving the master. The library calls
		// ReadMessage before it checks for close, so one message can be pushed after PeerClosed has been applied.
		a.qmu.Lock()
		delete(a.dropping, ev.peer)
		a.qmu.Unlock()
	case eventMetadata:
		a.setMetadata(ev.torrent, ev.numPieces)
	case eventTorrentClosed:
		a.dropTorrent(ev.torrent)
	case eventBarrier:
		close(ev.barrier)
	case eventSnapshot:
		ev.snapshot <- a.snapshotLocked(ev.torrent)
	}
}

// disconnect removes a tracked master, so its claims leave the state at once, and queues it for closing. Its later
// claims are dropped until its PeerClosed is applied, which clears the entry. The caller holds smu.
func (a *availabilityTracker) disconnect(peer availabilityPeer, reason string, disconnect *[]availabilityPeer) {
	if _, ok := a.peers[peer]; !ok {
		return
	}
	log.Printf("master availability: disconnecting a master: %s", reason)
	a.removeMaster(peer)
	a.qmu.Lock()
	a.dropping[peer] = struct{}{}
	a.qmu.Unlock()
	*disconnect = append(*disconnect, peer)
}

// addMaster registers a connection whose class is master. The first master of a torrent starts its metadata
// watcher. A connection that is already registered is left alone.
func (a *availabilityTracker) addMaster(peer availabilityPeer) {
	if _, ok := a.peers[peer]; ok {
		return
	}
	t := peer.Torrent()
	if t == nil {
		return
	}
	e := a.torrents[t]
	if e == nil {
		e = &torrentAvailability{masters: make(map[availabilityPeer]*masterState)}
		a.torrents[t] = e
		a.wg.Add(1)
		go a.watch(t)
	}
	a.nextID++
	m := &masterState{id: a.nextID, entry: e}
	a.peers[peer] = m
	e.masters[peer] = m
}

// removeMaster forgets a connection and the pieces it claimed. Later events for it are ignored.
func (a *availabilityTracker) removeMaster(peer availabilityPeer) {
	m := a.peers[peer]
	if m == nil {
		return
	}
	delete(a.peers, peer)
	e := m.entry
	delete(e.masters, peer)
	if e.known {
		m.forEachHeld(e.numPieces, func(p int) { e.counts[p]-- })
	}
}

// dropTorrent forgets a torrent that has closed, with all of its masters.
func (a *availabilityTracker) dropTorrent(t *torrent.Torrent) {
	e := a.torrents[t]
	if e == nil {
		return
	}
	for peer := range e.masters {
		delete(a.peers, peer)
	}
	delete(a.torrents, t)
}

// setMetadata normalizes a torrent's claims to its piece count. It runs once per torrent. Claims past the
// piece count are dropped, and the counts are built from what the masters hold.
func (a *availabilityTracker) setMetadata(t *torrent.Torrent, numPieces int) {
	e := a.torrents[t]
	if e == nil || e.known {
		return
	}
	e.known = true
	e.numPieces = numPieces
	e.counts = make([]int, numPieces)
	for _, m := range e.masters {
		if m.all {
			for p := range e.counts {
				e.counts[p]++
			}
			continue
		}
		m.claims.truncate(numPieces)
		m.claims.forEach(func(p int) { e.counts[p]++ })
	}
}

// applyClaim applies one claim, or disconnects its master when the policy requires it. The caller holds smu.
func (a *availabilityTracker) applyClaim(peer availabilityPeer, c peerClaim, disconnect *[]availabilityPeer) {
	m := a.peers[peer]
	if m == nil {
		return
	}
	switch c.typ {
	case pp.Have:
		if !m.entry.known && c.index >= unknownPieceLimit {
			a.disconnect(peer, "HAVE past the piece limit before metadata", disconnect)
			return
		}
		a.addPiece(m, c.index)
	case pp.HaveAll:
		a.setAll(m)
	case pp.HaveNone:
		a.setNone(m)
	case pp.Bitfield:
		if !m.entry.known && anyBitAtOrPast(c.bits, unknownPieceLimit) {
			a.disconnect(peer, "bitfield sets a piece past the piece limit before metadata", disconnect)
			return
		}
		a.setBitfield(m, c)
	}
}

// anyBitAtOrPast reports whether a set bit lies at or past bit in the packed bitfield bits. bit is a multiple of 8.
func anyBitAtOrPast(bits []byte, bit int) bool {
	for _, b := range bits[min(bit/8, len(bits)):] {
		if b != 0 {
			return true
		}
	}
	return false
}

// addPiece records a HAVE. A piece the master already has changes nothing. applyClaim has already disconnected
// a pre-metadata index past unknownPieceLimit, so the index fits in the state. Past the piece count, once it
// is known, the HAVE is ignored: the library has dropped the connection for it.
func (a *availabilityTracker) addPiece(m *masterState, index uint32) {
	e := m.entry
	if e.known && uint64(index) >= uint64(e.numPieces) {
		return
	}
	p := int(index)
	if m.holds(p) {
		return
	}
	m.claims.add(p)
	if e.known {
		e.counts[p]++
	}
}

// setAll records HAVE_ALL, which replaces the master's claims.
func (a *availabilityTracker) setAll(m *masterState) {
	if m.all {
		return
	}
	e := m.entry
	if e.known {
		for p := 0; p < e.numPieces; p++ {
			if !m.claims.has(p) {
				e.counts[p]++
			}
		}
	}
	m.all = true
	m.claims = nil
}

// setNone records HAVE_NONE, which replaces the master's claims with nothing.
func (a *availabilityTracker) setNone(m *masterState) {
	e := m.entry
	if e.known {
		m.forEachHeld(e.numPieces, func(p int) { e.counts[p]-- })
	}
	m.all = false
	m.claims = nil
}

// setBitfield records a BITFIELD, which replaces the master's claims. Once the piece count is known, bits past it
// are ignored, as the library ignores them. Before that, the bits are kept up to unknownPieceLimit. applyClaim
// has already disconnected a master with a set bit past the limit.
func (a *availabilityTracker) setBitfield(m *masterState, c peerClaim) {
	e := m.entry
	limit := min(c.bitCount, unknownPieceLimit)
	if e.known {
		limit = min(c.bitCount, e.numPieces)
	}
	var next pieceSet
	for p := 0; p < limit; p++ {
		if c.bits[p/8]&(0x80>>(p%8)) != 0 {
			next.add(p)
		}
	}
	if e.known {
		for p := 0; p < e.numPieces; p++ {
			was, now := m.holds(p), next.has(p)
			switch {
			case was && !now:
				e.counts[p]--
			case !was && now:
				e.counts[p]++
			}
		}
	}
	m.all = false
	m.claims = next
}

// holds reports whether the master claims piece p.
func (m *masterState) holds(p int) bool {
	return m.all || m.claims.has(p)
}

// forEachHeld calls fn for each piece below numPieces that the master claims.
func (m *masterState) forEachHeld(numPieces int, fn func(p int)) {
	if m.all {
		for p := 0; p < numPieces; p++ {
			fn(p)
		}
		return
	}
	m.claims.forEach(func(p int) {
		if p < numPieces {
			fn(p)
		}
	})
}

// watch reports a torrent's metadata and its end to the run goroutine. It reads metadata only after the
// GotInfo notification, and it never touches the state. It exits when the torrent closes or the tracker closes.
func (a *availabilityTracker) watch(t *torrent.Torrent) {
	defer a.wg.Done()
	select {
	case <-t.GotInfo():
		if info := t.Info(); info != nil {
			a.push(availabilityEvent{kind: eventMetadata, torrent: t, numPieces: info.NumPieces()})
		}
	case <-t.Closed():
		a.push(availabilityEvent{kind: eventTorrentClosed, torrent: t})
		return
	case <-a.done:
		return
	}
	select {
	case <-t.Closed():
		a.push(availabilityEvent{kind: eventTorrentClosed, torrent: t})
	case <-a.done:
	}
}

// AvailabilitySnapshot is a copy of one torrent's master availability. The caller may keep and read it from any
// goroutine. It reflects the events the tracker has applied, so a message received just before the call may not
// yet appear.
type AvailabilitySnapshot struct {
	// MetadataKnown reports whether the piece count is known. Until it is, the piece fields are unset.
	MetadataKnown bool
	NumPieces     int
	// PieceMasters[p] counts the connected masters that have piece p. Nil until metadata is known.
	PieceMasters []int
	// Masters lists every connected master of the torrent in connection order. A master that has connected but
	// sent no claims yet appears with no pieces. An empty list means no master is connected.
	Masters []MasterSnapshot
}

// MasterSnapshot is one connected master's availability.
type MasterSnapshot struct {
	// Connection orders masters by connection. A reconnect gets a new value, so it is a new master.
	Connection uint64
	// HasAll reports whether the master is known to have every piece: after HAVE_ALL, or after metadata once
	// every piece is claimed.
	HasAll bool
	// Pieces[p] reports whether the master has piece p. Nil until metadata is known.
	Pieces []bool
}

// Snapshot returns a copy of t's master availability. A torrent with no tracker entry gives an empty snapshot. A
// tracked torrent may have metadata and no connected masters after its last master disconnects. Snapshot does not
// block callbacks and does not wait for queued events, so it may omit a callback's event that is still queued. A
// decision that must include every event queued before it, such as session completion, uses SyncedSnapshot.
func (a *availabilityTracker) Snapshot(t *torrent.Torrent) AvailabilitySnapshot {
	a.smu.RLock()
	defer a.smu.RUnlock()
	return a.snapshotLocked(t)
}

// snapshotLocked returns a copy of t's state. The caller holds smu for reading or writing.
func (a *availabilityTracker) snapshotLocked(t *torrent.Torrent) AvailabilitySnapshot {
	var snap AvailabilitySnapshot
	e := a.torrents[t]
	if e == nil {
		return snap
	}
	snap.MetadataKnown = e.known
	if e.known {
		snap.NumPieces = e.numPieces
		snap.PieceMasters = append([]int(nil), e.counts...)
	}
	list := make([]*masterState, 0, len(e.masters))
	for _, m := range e.masters {
		list = append(list, m)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].id < list[j].id })
	for _, m := range list {
		ms := MasterSnapshot{Connection: m.id, HasAll: m.all}
		if e.known {
			ms.Pieces = make([]bool, e.numPieces)
			for p := range ms.Pieces {
				ms.Pieces[p] = m.holds(p)
			}
			ms.HasAll = m.all || m.claims.count() == e.numPieces
		}
		snap.Masters = append(snap.Masters, ms)
	}
	return snap
}

// Barrier waits until every event queued before the call has been applied, and returns true. If the tracker
// closes before the barrier is reached, it returns false without waiting. It does not take smu or a library
// lock, so it may be called from any goroutine outside a callback.
func (a *availabilityTracker) Barrier() bool {
	done := make(chan struct{})
	a.qmu.Lock()
	if a.closed {
		a.qmu.Unlock()
		return false
	}
	a.enqueueLocked(availabilityEvent{kind: eventBarrier, barrier: done})
	a.qmu.Unlock()
	select {
	case <-done:
		return true
	case <-a.done:
		return false
	}
}

// SyncedSnapshot returns a snapshot of t taken by the run goroutine at its FIFO position: every event queued
// before the call has been applied and no event queued after it has been applied to the returned snapshot. It
// returns false if the tracker closes before the snapshot event is applied. It does not take a library lock, so
// it may be called from any goroutine outside a callback.
func (a *availabilityTracker) SyncedSnapshot(t *torrent.Torrent) (AvailabilitySnapshot, bool) {
	reply := make(chan AvailabilitySnapshot, 1)
	a.qmu.Lock()
	if a.closed {
		a.qmu.Unlock()
		return AvailabilitySnapshot{}, false
	}
	a.enqueueLocked(availabilityEvent{kind: eventSnapshot, torrent: t, snapshot: reply})
	a.qmu.Unlock()
	select {
	case snap := <-reply:
		return snap, true
	case <-a.done:
		return AvailabilitySnapshot{}, false
	}
}

// Close stops the run goroutine, the metadata watchers, and the disconnect closers, and waits for them to exit.
// It wakes every callback waiting for queue room, and those callbacks return without queueing. Callbacks that run
// afterwards do nothing. When Close returns, the tracker holds no torrent, master, queued event, or accounting
// entry, so Snapshot is empty. Close is idempotent. The app closes the tracker before the client, because the
// client's Close waits for connections, and a connection's callback may be waiting here.
func (a *availabilityTracker) Close() {
	a.closeOnce.Do(func() {
		a.qmu.Lock()
		a.closed = true
		a.space.Broadcast()
		a.qmu.Unlock()
		close(a.done)
	})
	a.wg.Wait()
	// After wg.Wait, no goroutine touches the state. Callbacks change nothing once closed, so nothing can refill
	// what is cleared here. Fresh maps release the old entries, and the accounting goes with the queue it counted.
	a.smu.Lock()
	a.torrents = make(map[*torrent.Torrent]*torrentAvailability)
	a.peers = make(map[availabilityPeer]*masterState)
	a.smu.Unlock()
	a.qmu.Lock()
	a.queue = nil
	a.queuedBytes = 0
	a.peerBytes = make(map[availabilityPeer]int)
	a.dropping = make(map[availabilityPeer]struct{})
	a.qmu.Unlock()
}

// pieceSet is a bit set of piece indexes. Piece p is bit p%64 of word p/64.
type pieceSet []uint64

func (s pieceSet) has(p int) bool {
	w := p / 64
	return w < len(s) && s[w]&(uint64(1)<<uint(p%64)) != 0
}

func (s *pieceSet) add(p int) {
	w := p / 64
	for len(*s) <= w {
		*s = append(*s, 0)
	}
	(*s)[w] |= uint64(1) << uint(p%64)
}

// truncate removes every piece at or past n.
func (s *pieceSet) truncate(n int) {
	w, off := n/64, uint(n%64)
	if w >= len(*s) {
		return
	}
	if off == 0 {
		*s = (*s)[:w]
		return
	}
	(*s)[w] &= (uint64(1) << off) - 1
	*s = (*s)[:w+1]
}

func (s pieceSet) count() int {
	n := 0
	for _, word := range s {
		n += bits.OnesCount64(word)
	}
	return n
}

// forEach calls fn for each piece in ascending order.
func (s pieceSet) forEach(fn func(p int)) {
	for w, word := range s {
		for word != 0 {
			fn(w*64 + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
}
