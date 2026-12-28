package main

import (
	"errors"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

// Demand-driven piece scheduling (PLAN.md Step 11).
//
// The scheduler manages piece priorities from the connected-master availability view and the bounded
// piece buffer. A piece is wanted only while metadata is known, at least one master is connected,
// and at least one connected master lacks it. Requests are narrowed to pieces whose first-write
// reservation fits in the buffer's free blocks; pieces already admitted may finish because their
// whole length was charged on admission. A delivered piece is retired only after every currently
// connected master has it and the library has marked it complete, and only after any upload reader
// has closed (RetirePiece refuses pinned pieces).
//
// With no connected masters the empty set is never treated as "every master has it": demand is
// cancelled and buffered data is retained. Reconnecting masters contribute their fresh bitfield.
// A piece whose demand is cancelled has further writes blocked, so late chunks from in-flight
// requests cannot re-admit a released slot. Blocking is undone if demand returns.
//
// A registered session is complete once metadata is known and at least one master is connected and
// every currently connected master reports every piece. A completion decision is taken from a
// synchronized availability snapshot at a FIFO position in the tracker queue, so a master add or claim
// already queued before the check is applied and cannot be missed by a stale view. The scheduler stops
// tracking that session and invokes its completion callback after releasing the scheduler mutex, so the
// registry can drop the whole session (connections, storage, tracker stopped) without a lock-order
// cycle. Zero connected masters is never completion. A stale callback is harmless because the registry
// checks that the session is still the current session for its hash before dropping it.
//
// Callbacks never call the scheduler's library methods. The availability tracker, piece buffer,
// piece-state subscriptions, and the torrent write-error handler only signal wake. Reconciliation
// runs on the scheduler goroutine and takes the scheduler mutex, then calls buffer and library
// methods. Registry methods take the registry mutex then the scheduler mutex to add or remove a
// target; the scheduler calls the registry completion callback only with its own mutex released. The
// completion recheck waits for the tracker's FIFO snapshot event while the scheduler mutex is held;
// the tracker run goroutine takes only tracker locks and never calls the scheduler, registry, or
// client, so that wait forms no lock cycle.

const schedulerWakeChannelSize = 1

// demandMedia is the library-facing view of one scheduled torrent. Tests substitute a fake.
type demandMedia interface {
	availabilityKey() *torrent.Torrent
	info() *metainfo.Info
	allowDataDownload()
	setPiecePriority(index int, priority torrent.PiecePriority)
	updatePieceCompletion(index int)
	pieceState(index int) torrent.PieceState
}

// pieceStateSubscriber optionally provides piece-state notifications. A real torrent implements it;
// fakes in tests omit it and trigger reconciliation explicitly.
type pieceStateSubscriber interface {
	subscribePieceStates() (<-chan torrent.PieceStateChange, func())
}

// availabilitySource supplies the current connected-master view for a torrent.
type availabilitySource interface {
	Snapshot(t *torrent.Torrent) AvailabilitySnapshot
}

// synchronizedAvailabilitySource optionally supplies a snapshot serialized with the tracker queue. The
// real availabilityTracker implements it. Test fakes without a queue fall back to Snapshot.
type synchronizedAvailabilitySource interface {
	SyncedSnapshot(t *torrent.Torrent) (AvailabilitySnapshot, bool)
}

// liveDemandMedia adapts a registered torrent session to demandMedia.
type liveDemandMedia struct {
	session *torrentSession
}

func (m liveDemandMedia) availabilityKey() *torrent.Torrent { return m.session.torrent }
func (m liveDemandMedia) info() *metainfo.Info              { return m.session.torrent.Info() }
func (m liveDemandMedia) allowDataDownload()                { m.session.torrent.AllowDataDownload() }
func (m liveDemandMedia) setPiecePriority(index int, priority torrent.PiecePriority) {
	m.session.torrent.Piece(index).SetPriority(priority)
}
func (m liveDemandMedia) updatePieceCompletion(index int) {
	m.session.torrent.Piece(index).UpdateCompletion()
}
func (m liveDemandMedia) pieceState(index int) torrent.PieceState {
	return m.session.torrent.Piece(index).State()
}
func (m liveDemandMedia) subscribePieceStates() (<-chan torrent.PieceStateChange, func()) {
	sub := m.session.torrent.SubscribePieceStateChanges()
	return sub.Values, sub.Close
}

// demandScheduler reconciles master demand, priorities, and buffer capacity for all sessions of one
// app. Its goroutine is woken by availability changes, buffer changes, piece-state changes, registry
// add/remove, and storage write errors.
type demandScheduler struct {
	mu           sync.Mutex
	closed       bool
	nextID       uint64
	targets      map[*scheduledTarget]struct{}
	sessionByRef map[*torrentSession]*scheduledTarget
	buffer       *pieceBuffer
	availability availabilitySource

	wakeCh    chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	// onSessionComplete, if set, is called after a live session target is removed for completion. It
	// is called without scheduler.mu held so it may take the registry mutex.
	onSessionComplete func(*torrentSession)
	// onSessionFailure, if set, is called after a live session target is removed for a non-retryable
	// storage retirement error. It is called without scheduler.mu held so it may take the registry mutex.
	onSessionFailure func(*torrentSession, error)

	// demandPieces is the number of pieces currently missing from at least one connected master
	// across all targets. It is updated by reconcile and read by the metrics collector.
	demandPieces atomic.Int64
}

// scheduledTarget is the scheduler's per-torrent state. All fields except stop/stopOnce are guarded
// by demandScheduler.mu.
type scheduledTarget struct {
	id      uint64
	media   demandMedia
	storage *bufferTorrent
	session *torrentSession // nil for direct test targets

	priorities []torrent.PiecePriority // last priority applied by the scheduler
	active     []bool                  // pieces selected for fetching at least once
	blocked    []bool                  // pieces whose writes the scheduler blocked
	// allowEnabled records that the scheduler called AllowDataDownload for this torrent once metadata
	// was known and before applying its piece priorities.
	allowEnabled bool

	stop     chan struct{}
	stopOnce sync.Once
}

// newDemandScheduler returns a started scheduler over buffer and availability.
func newDemandScheduler(buffer *pieceBuffer, availability availabilitySource) *demandScheduler {
	s := newUnstartedDemandScheduler(buffer, availability)
	s.wg.Add(1)
	go s.run()
	return s
}

// newUnstartedDemandScheduler returns a scheduler whose reconcile is driven only by direct calls.
// Its wake channel still receives notifications, so tests can inspect state without goroutine races.
func newUnstartedDemandScheduler(buffer *pieceBuffer, availability availabilitySource) *demandScheduler {
	s := &demandScheduler{
		targets:      make(map[*scheduledTarget]struct{}),
		sessionByRef: make(map[*torrentSession]*scheduledTarget),
		buffer:       buffer,
		availability: availability,
		wakeCh:       make(chan struct{}, schedulerWakeChannelSize),
		done:         make(chan struct{}),
	}
	if buffer != nil {
		buffer.setOnChange(s.wake)
	}
	if tracker, ok := availability.(*availabilityTracker); ok {
		tracker.setOnChange(s.wake)
	}
	return s
}

// wake signals the reconciliation loop without blocking. It is safe from callbacks and observers.
func (s *demandScheduler) wake() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

func (s *demandScheduler) run() {
	defer s.wg.Done()
	for {
		select {
		case <-s.wakeCh:
			s.reconcile()
		case <-s.done:
			return
		}
	}
}

// Close stops the scheduler, releases its piece-state subscriptions, and clears its targets. It is
// idempotent.
func (s *demandScheduler) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.demandPieces.Store(0)
		close(s.done)
		for target := range s.targets {
			target.stopOnce.Do(func() { close(target.stop) })
		}
		s.targets = make(map[*scheduledTarget]struct{})
		s.sessionByRef = make(map[*torrentSession]*scheduledTarget)
		s.mu.Unlock()
		if s.buffer != nil {
			s.buffer.setOnChange(nil)
		}
		if tracker, ok := s.availability.(*availabilityTracker); ok {
			tracker.setOnChange(nil)
		}
	})
	s.wg.Wait()
	return nil
}

// demandPieceCount returns the last reconciled count of pieces missing from at least one connected
// master.
func (s *demandScheduler) demandPieceCount() int64 {
	return s.demandPieces.Load()
}

// setOnSessionComplete installs the callback used to drop a completed session. It is called once
// during app wiring, before sessions are added.
func (s *demandScheduler) setOnSessionComplete(fn func(*torrentSession)) {
	s.mu.Lock()
	s.onSessionComplete = fn
	s.mu.Unlock()
}

// setOnSessionFailure installs the callback used to tear down a session after a storage retirement
// I/O error. It is called once during app wiring, before sessions are added.
func (s *demandScheduler) setOnSessionFailure(fn func(*torrentSession, error)) {
	s.mu.Lock()
	s.onSessionFailure = fn
	s.mu.Unlock()
}

// addSession adds a newly registered session to the scheduler.
func (s *demandScheduler) addSession(sess *torrentSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	target := s.addTargetLocked(liveDemandMedia{session: sess}, sess.storage)
	target.session = sess
	s.sessionByRef[sess] = target
}

// removeSession removes a session before its torrent is dropped. Its write blocks and buffer pieces
// are released by the torrent drop; the scheduler only stops tracking it.
func (s *demandScheduler) removeSession(sess *torrentSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	target, ok := s.sessionByRef[sess]
	if !ok {
		return
	}
	s.removeTargetLocked(target)
}

// addTarget adds a target directly, for tests. It returns nil after Close.
func (s *demandScheduler) addTarget(media demandMedia, storage *bufferTorrent) *scheduledTarget {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	return s.addTargetLocked(media, storage)
}

func (s *demandScheduler) addTargetLocked(media demandMedia, storage *bufferTorrent) *scheduledTarget {
	s.nextID++
	target := &scheduledTarget{
		id:      s.nextID,
		media:   media,
		storage: storage,
		stop:    make(chan struct{}),
	}
	s.targets[target] = struct{}{}
	if subscriber, ok := media.(pieceStateSubscriber); ok {
		values, closeSub := subscriber.subscribePieceStates()
		s.wg.Add(1)
		go s.watchPieceStates(target, values, closeSub)
	}
	s.wake()
	return target
}

func (s *demandScheduler) removeTargetLocked(target *scheduledTarget) {
	if _, ok := s.targets[target]; !ok {
		return
	}
	delete(s.targets, target)
	if target.session != nil && s.sessionByRef[target.session] == target {
		delete(s.sessionByRef, target.session)
	}
	target.stopOnce.Do(func() { close(target.stop) })
	s.wake()
}

// removeTarget removes a direct test target.
func (s *demandScheduler) removeTarget(target *scheduledTarget) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeTargetLocked(target)
}

// watchPieceStates turns piece-state changes into scheduler wakeups. It never calls library methods.
func (s *demandScheduler) watchPieceStates(target *scheduledTarget, values <-chan torrent.PieceStateChange, closeSub func()) {
	defer s.wg.Done()
	defer closeSub()
	for {
		select {
		case _, ok := <-values:
			if !ok {
				return
			}
			s.wake()
		case <-target.stop:
			return
		case <-s.done:
			return
		}
	}
}

// pieceCharge is the number of buffer bytes charged for a piece of length bytes, matching
// pieceBuffer's admission accounting. It saturates instead of overflowing for absurd metadata.
func pieceCharge(length int64) int64 {
	if length <= 0 {
		return 0
	}
	blocks := (length-1)/pieceBlockSize + 1
	if blocks > math.MaxInt64/pieceBlockSize {
		return math.MaxInt64
	}
	return blocks * pieceBlockSize
}

// allMastersComplete reports whether snap has at least one connected master and every connected master
// holds every one of numPieces pieces.
func allMastersComplete(snap AvailabilitySnapshot, numPieces int) bool {
	if !snap.MetadataKnown || snap.NumPieces != numPieces || len(snap.Masters) == 0 || len(snap.PieceMasters) != numPieces {
		return false
	}
	masters := len(snap.Masters)
	for p := 0; p < numPieces; p++ {
		if snap.PieceMasters[p] != masters {
			return false
		}
	}
	return true
}

type sessionFailure struct {
	session *torrentSession
	err     error
}

// reconcile applies one scheduling pass and invokes teardown callbacks after releasing scheduler.mu.
func (s *demandScheduler) reconcile() {
	s.mu.Lock()
	if s.closed {
		s.demandPieces.Store(0)
		s.mu.Unlock()
		return
	}
	completed, failures, completeFn, failureFn := s.reconcileLocked()
	s.mu.Unlock()
	if completeFn != nil {
		for _, sess := range completed {
			completeFn(sess)
		}
	}
	if failureFn != nil {
		for _, failure := range failures {
			failureFn(failure.session, failure.err)
		}
	}
}

// reconcileLocked applies one scheduling pass. The caller holds scheduler.mu. It returns live sessions
// removed for completion or storage failure, and the callbacks to run after unlocking.
func (s *demandScheduler) reconcileLocked() ([]*torrentSession, []sessionFailure, func(*torrentSession), func(*torrentSession, error)) {
	targets := make([]*scheduledTarget, 0, len(s.targets))
	for target := range s.targets {
		targets = append(targets, target)
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].id < targets[j].id })

	type targetView struct {
		target    *scheduledTarget
		snap      AvailabilitySnapshot
		info      *metainfo.Info
		numPieces int
		known     bool
		complete  bool
		failed    bool
	}
	views := make([]targetView, len(targets))
	for i, target := range targets {
		v := &views[i]
		v.target = target
		v.snap = s.availability.Snapshot(target.media.availabilityKey())
		v.info = target.media.info()
		if !v.snap.MetadataKnown || v.info == nil {
			continue
		}
		num := v.info.NumPieces()
		if num != v.snap.NumPieces {
			continue
		}
		v.numPieces = num
		v.known = true
		if len(target.priorities) != num {
			target.priorities = make([]torrent.PiecePriority, num)
			target.active = make([]bool, num)
			target.blocked = make([]bool, num)
		}
	}

	// Detect live-session completion before demand selection. A connected master set is complete only
	// when it is non-empty and every connected master reports every piece; an empty set is not
	// completion. A candidate is revalidated against a synchronized snapshot so every tracker event
	// queued before the check is applied first; this prevents a stale snapshot from dropping a session
	// when a second master or a HAVE_NONE is already queued. Remove completed targets under this lock and
	// notify the registry after unlocking.
	var completed []*torrentSession
	var failures []sessionFailure
	for i := range views {
		v := &views[i]
		if !v.known || v.target.session == nil || len(v.snap.Masters) == 0 || !allMastersComplete(v.snap, v.numPieces) {
			continue
		}
		var snap AvailabilitySnapshot
		var ok bool
		if synced, supportsSync := s.availability.(synchronizedAvailabilitySource); supportsSync {
			snap, ok = synced.SyncedSnapshot(v.target.media.availabilityKey())
		} else {
			snap, ok = s.availability.Snapshot(v.target.media.availabilityKey()), true
		}
		if !ok {
			// The tracker closed before the synchronized snapshot was taken. Do not complete from a view
			// that could no longer be refreshed.
			v.snap = AvailabilitySnapshot{}
			v.known = false
			continue
		}
		v.snap = snap
		if !v.snap.MetadataKnown || v.snap.NumPieces != v.numPieces || len(v.snap.PieceMasters) != v.numPieces {
			v.known = false
			continue
		}
		if !allMastersComplete(v.snap, v.numPieces) {
			continue
		}
		v.complete = true
		completed = append(completed, v.target.session)
		s.removeTargetLocked(v.target)
	}
	completeFn := s.onSessionComplete
	failureFn := s.onSessionFailure

	var demand int64
	for i := range views {
		v := &views[i]
		if !v.known || v.complete {
			continue
		}
		numMasters := len(v.snap.Masters)
		if numMasters == 0 {
			continue
		}
		for p := 0; p < v.numPieces; p++ {
			if v.snap.PieceMasters[p] < numMasters {
				demand++
			}
		}
	}
	s.demandPieces.Store(demand)

	// Allow data download only after metadata is known and before any piece priority is changed.
	// With all per-piece priorities still at their default None, AllowDataDownload cannot schedule a
	// request; every desired priority is applied below. Enabling before setting priorities avoids the
	// library's request-order invariant while downloads are disallowed.
	for i := range views {
		if !views[i].known || views[i].complete || views[i].target.allowEnabled {
			continue
		}
		views[i].target.media.allowDataDownload()
		views[i].target.allowEnabled = true
	}

	type completionSync struct {
		target *scheduledTarget
		index  int
	}
	var syncs []completionSync
	handleRetireError := func(v *targetView, t *scheduledTarget, index int, err error) {
		if errors.Is(err, errPieceInUse) {
			return // retryable pin case
		}
		// The buffer has already invalidated the piece before failing. Refresh the library's
		// completion cache so it cannot keep serving it as complete, remove this target so it is not
		// retried, and drop the affected registered session after unlocking if there is one.
		syncs = append(syncs, completionSync{target: t, index: index})
		v.failed = true
		if t.session != nil {
			failures = append(failures, sessionFailure{session: t.session, err: err})
		}
		s.removeTargetLocked(t)
	}

	// First pass: release delivered complete pieces and block writes for pieces whose demand has
	// stopped. This frees capacity before the demand selection below. A piece is "all-have" only
	// when at least one master is connected, so an empty master set is never completion.
	for i := range views {
		v := &views[i]
		if !v.known || v.complete || v.failed {
			continue
		}
		t := v.target
		numMasters := len(v.snap.Masters)
		for p := 0; p < v.numPieces; p++ {
			st := t.storage.pieceStatus(p)
			allHave := numMasters > 0 && v.snap.PieceMasters[p] == numMasters
			switch {
			case allHave && st.Buffered && st.Complete:
				// Retire only after the library has confirmed completion and is not hashing or
				// marking the piece, so a release cannot race a storage-marking transition.
				ps := t.media.pieceState(p)
				if ps.Checking || ps.Marking || !ps.Completion.Ok || !ps.Completion.Complete {
					continue
				}
				existed, err := t.storage.RetirePiece(p)
				if err != nil {
					handleRetireError(v, t, p, err)
					break
				}
				t.blocked[p] = true
				if existed {
					syncs = append(syncs, completionSync{target: t, index: p})
				} else if t.priorities[p] != torrent.PiecePriorityNone {
					syncs = append(syncs, completionSync{target: t, index: p})
				}
			case allHave && st.Buffered && !st.Complete:
				// A partial piece cannot be safely released and refetched with the library's
				// received-chunk bookkeeping, so keep its reservation and stop further chunks.
				if !t.blocked[p] {
					t.storage.BlockPieceWrites(p)
					t.blocked[p] = true
				}
			case allHave && !st.Buffered && t.active[p] && !t.blocked[p]:
				// A previously selected piece that never wrote still needs late chunks rejected.
				existed, err := t.storage.RetirePiece(p)
				if err != nil {
					handleRetireError(v, t, p, err)
					break
				}
				t.blocked[p] = true
				if existed || t.priorities[p] != torrent.PiecePriorityNone {
					syncs = append(syncs, completionSync{target: t, index: p})
				}
			}
		}
		if v.failed {
			continue
		}
		if numMasters == 0 {
			for p := 0; p < v.numPieces; p++ {
				if !t.active[p] || t.blocked[p] {
					continue
				}
				st := t.storage.pieceStatus(p)
				if st.Buffered && st.Complete {
					// Keep completed data available; the empty master set is not completion.
					continue
				}
				t.storage.BlockPieceWrites(p)
				t.blocked[p] = true
			}
		}
	}

	// Second pass: select demanded pieces within free capacity and apply priority changes.
	available := int64(0)
	if s.buffer != nil {
		available = s.buffer.Stats().FreeBytes
	}
	for i := range views {
		v := &views[i]
		if !v.known || v.complete || v.failed {
			continue
		}
		t := v.target
		numMasters := len(v.snap.Masters)
		for p := 0; p < v.numPieces; p++ {
			desired := torrent.PiecePriorityNone
			if numMasters > 0 && v.snap.PieceMasters[p] < numMasters {
				st := t.storage.pieceStatus(p)
				switch {
				case st.Buffered && st.Complete:
					// Already complete in the relay; wait for masters to receive it, then release.
				case st.Buffered:
					// The whole piece was charged on admission, so finishing it needs no new capacity.
					desired = torrent.PiecePriorityNormal
					t.active[p] = true
					if t.blocked[p] {
						t.storage.UnblockPieceWrites(p)
						t.blocked[p] = false
					}
				default:
					charge := pieceCharge(v.info.Piece(p).Length())
					if charge <= available {
						available -= charge
						desired = torrent.PiecePriorityNormal
						t.active[p] = true
						if t.blocked[p] {
							t.storage.UnblockPieceWrites(p)
							t.blocked[p] = false
						}
					} else if t.active[p] && !t.blocked[p] {
						// Paused by capacity: reject late chunks until capacity allows a retry.
						t.storage.BlockPieceWrites(p)
						t.blocked[p] = true
					}
				}
			}
			if t.priorities[p] != desired {
				t.media.setPiecePriority(p, desired)
				t.priorities[p] = desired
			}
		}
	}

	// Completion cache updates happen after priorities are cleared, so the library does not fold a
	// released piece back into pending requests.
	for _, sync := range syncs {
		sync.target.media.updatePieceCompletion(sync.index)
	}
	return completed, failures, completeFn, failureFn
}
