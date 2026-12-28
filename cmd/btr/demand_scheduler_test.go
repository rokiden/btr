package main

import (
	"bytes"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

type priorityChange struct {
	index    int
	priority torrent.PiecePriority
}

// fakeDemandMedia records the library calls the scheduler makes and lets tests set piece completion.
type fakeDemandMedia struct {
	key            *torrent.Torrent
	infoData       *metainfo.Info
	priorities     map[int]torrent.PiecePriority
	setCalls       []priorityChange
	allowCalls     int
	completionSync []int
	libraryDone    []bool
}

func newFakeDemandMedia(numPieces int, pieceLength int64) *fakeDemandMedia {
	return &fakeDemandMedia{
		key: newFakeTorrent(),
		infoData: &metainfo.Info{
			Name:        "scheduler-test",
			PieceLength: pieceLength,
			Length:      int64(numPieces) * pieceLength,
			Pieces:      make([]byte, numPieces*20),
		},
		priorities:  make(map[int]torrent.PiecePriority),
		libraryDone: make([]bool, numPieces),
	}
}

func (m *fakeDemandMedia) availabilityKey() *torrent.Torrent { return m.key }
func (m *fakeDemandMedia) info() *metainfo.Info              { return m.infoData }
func (m *fakeDemandMedia) allowDataDownload()                { m.allowCalls++ }
func (m *fakeDemandMedia) setPiecePriority(index int, priority torrent.PiecePriority) {
	m.setCalls = append(m.setCalls, priorityChange{index: index, priority: priority})
	m.priorities[index] = priority
}
func (m *fakeDemandMedia) updatePieceCompletion(index int) {
	m.completionSync = append(m.completionSync, index)
	m.libraryDone[index] = false
}
func (m *fakeDemandMedia) pieceState(index int) torrent.PieceState {
	return torrent.PieceState{
		Completion: storage.Completion{Ok: true, Complete: m.libraryDone[index]},
	}
}

// fakeAvailability returns the snapshots tests set for each torrent key.
type fakeAvailability struct {
	mu    sync.Mutex
	snaps map[*torrent.Torrent]AvailabilitySnapshot
}

func newFakeAvailability() *fakeAvailability {
	return &fakeAvailability{snaps: make(map[*torrent.Torrent]AvailabilitySnapshot)}
}

func (f *fakeAvailability) set(t *torrent.Torrent, snap AvailabilitySnapshot) {
	f.mu.Lock()
	f.snaps[t] = snap
	f.mu.Unlock()
}

func (f *fakeAvailability) Snapshot(t *torrent.Torrent) AvailabilitySnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snaps[t]
}

func availabilityWith(numPieces int, masters ...[]bool) AvailabilitySnapshot {
	snap := AvailabilitySnapshot{
		MetadataKnown: true,
		NumPieces:     numPieces,
		PieceMasters:  make([]int, numPieces),
		Masters:       make([]MasterSnapshot, len(masters)),
	}
	for i, pieces := range masters {
		ms := MasterSnapshot{Connection: uint64(i + 1), Pieces: append([]bool(nil), pieces...)}
		all := true
		for p := 0; p < numPieces; p++ {
			if p < len(pieces) && pieces[p] {
				snap.PieceMasters[p]++
			} else {
				all = false
			}
		}
		ms.HasAll = all
		snap.Masters[i] = ms
	}
	return snap
}

func piecesOf(numPieces int, have ...int) []bool {
	out := make([]bool, numPieces)
	for _, p := range have {
		out[p] = true
	}
	return out
}

type schedulerFixture struct {
	t      *testing.T
	buffer *pieceBuffer
	handle *bufferTorrent
	avail  *fakeAvailability
	sched  *demandScheduler
	media  *fakeDemandMedia
	target *scheduledTarget
}

func newSchedulerFixture(t *testing.T, blocks, numPieces int, pieceLength int64) *schedulerFixture {
	t.Helper()
	buffer := newTestPieceBuffer(t, blocks)
	handle := openTestTorrent(t, buffer)
	avail := newFakeAvailability()
	sched := newUnstartedDemandScheduler(buffer, avail)
	media := newFakeDemandMedia(numPieces, pieceLength)
	target := sched.addTarget(media, handle)
	t.Cleanup(func() {
		sched.Close()
		handle.Close()
		buffer.Close()
	})
	return &schedulerFixture{
		t:      t,
		buffer: buffer,
		handle: handle,
		avail:  avail,
		sched:  sched,
		media:  media,
		target: target,
	}
}

func (f *schedulerFixture) setMasters(masters ...[]bool) {
	f.avail.set(f.media.key, availabilityWith(len(f.media.infoData.Pieces)/20, masters...))
}

func (f *schedulerFixture) reconcile() {
	f.t.Helper()
	f.sched.reconcile()
}

func (f *schedulerFixture) completePiece(index int) {
	f.t.Helper()
	length := f.media.infoData.Piece(index).Length()
	p := testPiece(f.handle, index, length)
	if _, err := p.WriteAt(pattern(int(length), byte(index+1)), 0); err != nil {
		f.t.Fatalf("write piece %d: %v", index, err)
	}
	if err := p.MarkComplete(); err != nil {
		f.t.Fatalf("complete piece %d: %v", index, err)
	}
	f.media.libraryDone[index] = true
}

func (f *schedulerFixture) priority(index int) torrent.PiecePriority {
	if p, ok := f.media.priorities[index]; ok {
		return p
	}
	return torrent.PiecePriorityNone
}

func (f *schedulerFixture) requirePriorities(want ...torrent.PiecePriority) {
	f.t.Helper()
	for i, exp := range want {
		if got := f.priority(i); got != exp {
			f.t.Fatalf("piece %d priority = %v, want %v (all calls: %+v)", i, got, exp, f.media.setCalls)
		}
	}
}

func TestSchedulerRequestsUnionOfMasterDemandAndCancels(t *testing.T) {
	f := newSchedulerFixture(t, 4, 4, testBlock)
	// m1={0,1}, m2={1,2}: p0 is missing m2, p1 is held by both, p2 missing m1, p3 missing both.
	f.setMasters(piecesOf(4, 0, 1), piecesOf(4, 1, 2))
	f.reconcile()
	if f.media.allowCalls != 1 {
		t.Fatalf("AllowDataDownload calls = %d, want 1", f.media.allowCalls)
	}
	f.requirePriorities(torrent.PiecePriorityNormal, torrent.PiecePriorityNone,
		torrent.PiecePriorityNormal, torrent.PiecePriorityNormal)
	if len(f.media.setCalls) != 3 {
		t.Fatalf("priority set calls = %+v, want changes only for the three demanded pieces", f.media.setCalls)
	}

	// m1 gains piece 2; now p2 is held by both masters and must be cancelled.
	f.setMasters(piecesOf(4, 0, 1, 2), piecesOf(4, 1, 2))
	beforeCalls := len(f.media.setCalls)
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNormal, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNormal)
	if got := f.media.setCalls[beforeCalls:]; !reflect.DeepEqual(got, []priorityChange{{2, torrent.PiecePriorityNone}}) {
		t.Fatalf("cancellation calls = %+v, want only piece 2 to None", got)
	}

	// Both masters announce every piece: all demand stops. Nothing was buffered, so nothing is released.
	f.setMasters(piecesOf(4, 0, 1, 2, 3), piecesOf(4, 0, 1, 2, 3))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNone)
	if f.media.allowCalls != 1 {
		t.Fatalf("AllowDataDownload called %d times, want once", f.media.allowCalls)
	}
}

func TestSchedulerWaitsWithoutMastersAndNeverTreatsEmptySetAsComplete(t *testing.T) {
	f := newSchedulerFixture(t, 2, 2, testBlock)
	// One completed piece is already buffered before any master connects.
	f.completePiece(0)
	f.setMasters() // no connected masters
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone)
	if stats := f.buffer.Stats(); stats.Pieces != 1 || stats.UsedBytes != testBlock {
		t.Fatalf("with no masters stats = %+v, want the completed piece retained", stats)
	}
	if len(f.media.completionSync) != 0 {
		t.Fatalf("completion synced with no masters: %v", f.media.completionSync)
	}

	// A connected master that has piece 0 makes piece 1 wanted, and piece 0 delivered.
	f.setMasters(piecesOf(2, 0))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNormal)
	if stats := f.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("after delivered piece release stats = %+v, want empty buffer", stats)
	}
	if !reflect.DeepEqual(f.media.completionSync, []int{0}) {
		t.Fatalf("completion syncs = %v, want [0]", f.media.completionSync)
	}
}

func TestSchedulerCancelsAndBlocksWritesWhenMastersDisconnectThenResumesOnReconnect(t *testing.T) {
	f := newSchedulerFixture(t, 1, 1, testBlock)
	f.setMasters(piecesOf(1)) // one master lacks piece 0
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNormal)
	if !f.target.active[0] || f.target.blocked[0] {
		t.Fatalf("active=%t blocked=%t after selection, want active and unblocked", f.target.active[0], f.target.blocked[0])
	}

	// Disconnect: demand stops, and late chunks for the selected piece are rejected.
	f.setMasters()
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone)
	if !f.target.blocked[0] {
		t.Fatal("piece was not write-blocked after its demand disappeared")
	}
	if _, err := testPiece(f.handle, 0, testBlock).WriteAt([]byte{1}, 0); !errors.Is(err, errPieceBlocked) {
		t.Fatalf("late write while disconnected: err = %v, want errPieceBlocked", err)
	}
	if stats := f.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("blocked write admitted data: %+v", stats)
	}

	// A fresh connection with a bitfield lacking piece 0 resumes demand and unblocks writes.
	f.setMasters(piecesOf(1))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNormal)
	if f.target.blocked[0] {
		t.Fatal("piece stayed blocked after demand returned")
	}
	if _, err := testPiece(f.handle, 0, testBlock).WriteAt([]byte{7}, 0); err != nil {
		t.Fatalf("write after reconnect: %v", err)
	}
	if got := f.buffer.Stats(); got.UsedBytes != testBlock {
		t.Fatalf("write after reconnect used %d bytes, want %d", got.UsedBytes, testBlock)
	}
}

func TestSchedulerCapacityBackpressureEvictionAndCompletionCleanup(t *testing.T) {
	f := newSchedulerFixture(t, 2, 3, testBlock)
	f.setMasters(piecesOf(3))
	f.reconcile()
	// Two one-block pieces fit; the third is paused.
	f.requirePriorities(torrent.PiecePriorityNormal, torrent.PiecePriorityNormal, torrent.PiecePriorityNone)
	// Complete both admitted pieces. The master still lacks them, so they are retained and the third
	// piece remains backpressured.
	f.completePiece(0)
	f.completePiece(1)
	if _, err := testPiece(f.handle, 2, testBlock).WriteAt([]byte{1}, 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("write beyond hard cap: err = %v, want errBufferFull", err)
	}
	if stats := f.buffer.Stats(); stats.UsedBytes != 2*testBlock || stats.Pieces != 2 {
		t.Fatalf("over-cap write changed stats: %+v", stats)
	}
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone, torrent.PiecePriorityNone)
	if stats := f.buffer.Stats(); stats.UsedBytes != 2*testBlock || stats.Pieces != 2 {
		t.Fatalf("retained pieces stats = %+v, want both pieces retained", stats)
	}

	// The master gets piece 0: it is evicted and its slot is reused by piece 2.
	f.setMasters(piecesOf(3, 0))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone, torrent.PiecePriorityNormal)
	if got := f.media.completionSync; !reflect.DeepEqual(got, []int{0}) {
		t.Fatalf("completion syncs after eviction = %v, want [0]", got)
	}
	stats := f.buffer.Stats()
	if stats.Pieces != 1 || stats.UsedBytes != testBlock {
		t.Fatalf("after eviction stats = %+v, want piece 1 retained and piece 0 freed", stats)
	}

	// Complete piece 2, then the master reports all pieces: every buffered piece is cleaned up.
	f.completePiece(2)
	f.setMasters(piecesOf(3, 0, 1, 2))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone, torrent.PiecePriorityNone)
	if stats := f.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 || stats.FreeBytes != stats.CapacityBytes {
		t.Fatalf("after completion cleanup stats = %+v, want empty pool", stats)
	}
	if got := f.media.completionSync; !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("completion syncs = %v, want [0 1 2]", got)
	}

	// A further pass with the same state is a no-op.
	f.reconcile()
	if got := f.media.completionSync; len(got) != 3 {
		t.Fatalf("repeated pass repeated completion syncs: %v", got)
	}
}

func TestSchedulerDisconnectReconnectUsesCurrentBitfields(t *testing.T) {
	f := newSchedulerFixture(t, 4, 4, testBlock)
	// m1={0}, m2={0,1}; p1 is missing m1, p2/p3 missing both.
	f.setMasters(piecesOf(4, 0), piecesOf(4, 0, 1))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNormal,
		torrent.PiecePriorityNormal, torrent.PiecePriorityNormal)
	f.completePiece(1)
	f.completePiece(2)

	// m1 disconnects. Its demand for piece 1 disappears; m2 has piece 1, so it is released. Piece 2 is
	// still missing from m2 and retained. Piece 3 is still demanded.
	f.setMasters(piecesOf(4, 0, 1))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNormal)
	stats := f.buffer.Stats()
	if stats.Pieces != 1 || stats.UsedBytes != testBlock {
		t.Fatalf("after m1 disconnect stats = %+v, want only piece 2 retained", stats)
	}
	if !reflect.DeepEqual(f.media.completionSync, []int{1}) {
		t.Fatalf("completion syncs = %v, want [1]", f.media.completionSync)
	}

	// Last master disconnects: demand stops, but piece 2 is retained because the empty master set is not
	// completion.
	f.setMasters()
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNone)
	stats = f.buffer.Stats()
	if stats.Pieces != 1 || stats.UsedBytes != testBlock {
		t.Fatalf("with no masters stats = %+v, want piece 2 retained", stats)
	}

	// Reconnect with a fresh bitfield that already has piece 2: piece 2 is released. It lacks piece 3,
	// so only piece 3 becomes wanted again.
	f.setMasters(piecesOf(4, 0, 1, 2))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNormal)
	stats = f.buffer.Stats()
	if stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("after reconnect delivered stats = %+v, want empty pool", stats)
	}

	// The reconnect's later HAVE completes its set: demand for piece 3 is cancelled.
	f.setMasters(piecesOf(4, 0, 1, 2, 3))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone, torrent.PiecePriorityNone,
		torrent.PiecePriorityNone, torrent.PiecePriorityNone)
}

func TestSchedulerRetainsPinnedPieceUntilInFlightUploadDrains(t *testing.T) {
	f := newSchedulerFixture(t, 1, 1, testBlock)
	f.completePiece(0)
	p := testPiece(f.handle, 0, testBlock)
	want := pattern(testBlock, 1)
	reader, err := p.NewReader()
	if err != nil {
		t.Fatalf("pin piece: %v", err)
	}
	f.setMasters(piecesOf(1, 0))
	f.reconcile()
	stats := f.buffer.Stats()
	if stats.Pieces != 1 || stats.PinnedBytes != testBlock || stats.UsedBytes != testBlock {
		t.Fatalf("pinned release stats = %+v, want piece retained and pinned", stats)
	}
	if len(f.media.completionSync) != 0 {
		t.Fatalf("completion synced while piece was pinned: %v", f.media.completionSync)
	}
	got := make([]byte, testBlock)
	if n, err := reader.ReadAt(got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
		t.Fatalf("pinned upload read = %d, %v, data intact = %t", n, err, bytes.Equal(got, want))
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	f.reconcile()
	if stats := f.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("after upload drain stats = %+v, want empty pool", stats)
	}
	if !reflect.DeepEqual(f.media.completionSync, []int{0}) {
		t.Fatalf("completion syncs after drain = %v, want [0]", f.media.completionSync)
	}
}

func TestSchedulerHoldsPartialPieceOnDisconnectWithoutReleasingSlot(t *testing.T) {
	f := newSchedulerFixture(t, 2, 1, 2*testBlock)
	f.setMasters(piecesOf(1))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNormal)

	// Admit a partial piece, then disconnect the only master.
	p := testPiece(f.handle, 0, 2*testBlock)
	if _, err := p.WriteAt(pattern(testBlock, 3), 0); err != nil {
		t.Fatalf("partial write: %v", err)
	}
	f.setMasters()
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNone)
	stats := f.buffer.Stats()
	if stats.Pieces != 1 || stats.UsedBytes != 2*testBlock || stats.ReservedBytes != 2*testBlock {
		t.Fatalf("partial piece after disconnect stats = %+v, want reservation retained", stats)
	}
	if _, err := p.WriteAt([]byte{1}, testBlock); !errors.Is(err, errPieceBlocked) {
		t.Fatalf("late partial write after disconnect: err = %v, want errPieceBlocked", err)
	}

	// Reconnect still missing the piece: resume and complete it.
	f.setMasters(piecesOf(1))
	f.reconcile()
	f.requirePriorities(torrent.PiecePriorityNormal)
	if _, err := p.WriteAt(pattern(testBlock, 4), testBlock); err != nil {
		t.Fatalf("resumed partial write: %v", err)
	}
	if err := p.MarkComplete(); err != nil {
		t.Fatal(err)
	}
	f.media.libraryDone[0] = true
	f.setMasters(piecesOf(1, 0))
	f.reconcile()
	if stats := f.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("partial piece after delivery stats = %+v, want released", stats)
	}
}

func TestSchedulerCloseClearsTargets(t *testing.T) {
	f := newSchedulerFixture(t, 1, 1, testBlock)
	if err := f.sched.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.sched.reconcile()
	if f.media.allowCalls != 0 || len(f.media.setCalls) != 0 {
		t.Fatalf("reconcile after Close made calls: allow=%d priorities=%v", f.media.allowCalls, f.media.setCalls)
	}
	if err := f.sched.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestSchedulerDropsRegisteredSessionOnRetirementIOError(t *testing.T) {
	tt := newMemTorrent(t, 2)
	f := newRegistryFixture(t, 8, 2)
	s := f.register(t, tt.hash, nil)
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	// Buffer piece 0 complete and refresh the library cache so the scheduler sees it as complete.
	writePiece(t, s.storage.Impl(), tt, 0)
	s.torrent.Piece(0).UpdateCompletion()
	if got := s.torrent.Piece(0).State().Completion; !got.Ok || !got.Complete {
		t.Fatalf("library completion before failure = %+v, want complete", got)
	}

	avail := newFakeAvailability()
	sched := newUnstartedDemandScheduler(f.buffer, avail)
	t.Cleanup(func() { _ = sched.Close() })
	f.registry.setScheduler(sched)
	// The one master already has piece 0 but lacks piece 1, so the session is not mutually complete.
	avail.set(s.torrent, availabilityWith(2, []bool{true, false}))

	f.buffer.mu.Lock()
	f.buffer.writeAt = func([]byte, int64) (int, error) {
		return 0, errors.New("injected retirement I/O failure")
	}
	f.buffer.mu.Unlock()
	defer func() {
		f.buffer.mu.Lock()
		f.buffer.writeAt = nil
		f.buffer.mu.Unlock()
	}()

	reconciled := make(chan struct{})
	go func() {
		sched.reconcile()
		close(reconciled)
	}()
	select {
	case <-reconciled:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler reconcile deadlocked; session failure callback ran under scheduler lock")
	}

	if _, ok := f.registry.Lookup(tt.hash); ok {
		t.Fatal("session remained registered after retirement I/O failure")
	}
	select {
	case <-s.torrent.Closed():
	default:
		t.Fatal("torrent was not closed after retirement I/O failure")
	}
	if got := f.buffer.Stats().OpenTorrents; got != 0 {
		t.Fatalf("open buffer handles after failure teardown = %d, want 0", got)
	}
	if got := s.torrent.Piece(0).State().Completion; got.Complete {
		t.Fatalf("library completion cache still reports piece complete: %+v", got)
	}
	st := s.storage.pieceStatus(0)
	if !st.Buffered || st.Complete || !st.Invalid {
		t.Fatalf("piece status after failure teardown = %+v, want buffered, incomplete, invalid", st)
	}
	p := testPiece(s.storage, 0, testPieceLength)
	if got := p.Completion(); got.Complete {
		t.Fatalf("storage Completion after failure = %+v, want incomplete", got)
	}
	if _, err := p.ReadAt(make([]byte, 4), 0); !errors.Is(err, errPieceInvalid) {
		t.Fatalf("ReadAt after failure teardown error = %v, want errPieceInvalid", err)
	}
	if _, err := p.NewReader(); err == nil {
		t.Fatal("NewReader after failure teardown succeeded, want rejection")
	}
	if active, expired := f.registry.leaseMetrics(); active != 0 || expired != 0 {
		t.Fatalf("lease metrics after failure teardown = active %d, expired %d; want 0, 0", active, expired)
	}
}
