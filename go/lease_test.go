package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// fakeClock is a lease clock that moves only when a test moves it. Its timers run synchronously inside
// Advance, on the calling goroutine, so when Advance returns every expiry it made due has been processed.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	clock *fakeClock
	when  time.Time
	f     func()
	done  bool // fired or stopped; guarded by clock.mu
}

var _ leaseClock = (*fakeClock)(nil)

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) leaseTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{clock: c, when: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	return t
}

func (t *fakeTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.done {
		return false
	}
	t.done = true
	return true
}

// Advance moves the clock forward by d. Each armed timer whose deadline is at or before the new time
// runs, in deadline order, with Now equal to its deadline. A callback may arm new timers, and any that
// are due run in the same call. Callbacks run without the clock's lock held.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	const maxCallbacks = 100000 // a timer that re-arms without progress must fail the test, not hang it
	for fired := 0; ; fired++ {
		c.mu.Lock()
		next := c.nextDueLocked(target)
		if next == nil {
			if target.After(c.now) {
				c.now = target
			}
			c.mu.Unlock()
			return
		}
		if fired == maxCallbacks {
			c.mu.Unlock()
			panic("fakeClock: timers keep firing without the clock advancing")
		}
		next.done = true
		if next.when.After(c.now) {
			c.now = next.when
		}
		c.mu.Unlock()
		next.f()
	}
}

// Set moves the clock to t without running any timer. It models a deadline that has passed before its
// expiry timer ran, which the registry must still enforce.
func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// Pending returns the number of armed timers.
func (c *fakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.done {
			n++
		}
	}
	return n
}

// nextDueLocked returns the armed timer with the earliest deadline at or before target, or nil. It also
// drops finished timers. The caller holds c.mu. Ties go to the timer armed first.
func (c *fakeClock) nextDueLocked(target time.Time) *fakeTimer {
	var live []*fakeTimer
	var next *fakeTimer
	for _, t := range c.timers {
		if t.done {
			continue
		}
		live = append(live, t)
		if !t.when.After(target) && (next == nil || t.when.Before(next.when)) {
			next = t
		}
	}
	c.timers = live
	return next
}

const testLeaseTerm = 10 * time.Second

// registerWithLease registers h with lease on the registry and requires a new session.
func registerWithLease(t *testing.T, r *torrentRegistry, h metainfo.Hash, lease time.Duration) *torrentSession {
	t.Helper()
	s, reg, err := r.Register(h, nil, lease)
	if err != nil || !reg.created {
		t.Fatalf("Register(%x) = created %t, err %v; want a new session", h, reg.created, err)
	}
	return s
}

// requireLive requires that h resolves to want and that its torrent is open.
func requireLive(t *testing.T, r *torrentRegistry, h metainfo.Hash, want *torrentSession) {
	t.Helper()
	got, ok := r.Lookup(h)
	if !ok || got != want {
		t.Fatalf("Lookup(%x) = %p, %t; want the live session %p", h, got, ok, want)
	}
	select {
	case <-want.torrent.Closed():
		t.Fatalf("live session %x has a closed torrent", h)
	default:
	}
}

// requireTornDown requires that the session for h is gone everywhere: the registry, the client, and
// the torrent itself, which must be closed.
func requireTornDown(t *testing.T, r *torrentRegistry, h metainfo.Hash, s *torrentSession) {
	t.Helper()
	if r.Contains(h) || !sessionAbsent(r, h) {
		t.Fatalf("session %x is still registered", h)
	}
	if _, ok := r.client.Torrent(h); ok {
		t.Fatalf("torrent %x is still in the client", h)
	}
	select {
	case <-s.torrent.Closed():
	default:
		t.Fatalf("torrent %x is not closed", h)
	}
}

// requireReplaced requires that old was torn down and that the client now holds fresh's torrent, not
// old's, for the same hash.
func requireReplaced(t *testing.T, old, fresh *torrentSession) {
	t.Helper()
	select {
	case <-old.torrent.Closed():
	default:
		t.Fatalf("expired torrent %x is still open", old.infoHash)
	}
	if fresh == old {
		t.Fatalf("session %x was reused after expiry", old.infoHash)
	}
	if tor, ok := old.registry.client.Torrent(old.infoHash); !ok || tor != fresh.torrent {
		t.Fatalf("client torrent for %x is not the replacement", old.infoHash)
	}
}

// sessionAbsent reports whether h has no session in r.
func sessionAbsent(r *torrentRegistry, h metainfo.Hash) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.sessions[h]
	return !ok
}

// TestLeaseRenewalBeforeDeadlineRetainsSession checks that a renewal made before the deadline keeps the
// session, moves its deadline, and that the superseded deadline no longer expires anything.
func TestLeaseRenewalBeforeDeadlineRetainsSession(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xa1)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)

	clock.Advance(9 * time.Second)
	again, reg, err := f.registry.Register(h, nil, testLeaseTerm)
	if err != nil || reg.created || again != s {
		t.Fatalf("renewal = created %t, err %v, same session %t", reg.created, err, again == s)
	}
	renewedAt := clock.Now()
	if !reg.leaseExpires.Equal(renewedAt.Add(testLeaseTerm)) || !sessionLease(s).Equal(renewedAt.Add(testLeaseTerm)) {
		t.Fatalf("renewed deadline = %s, want %s", reg.leaseExpires, renewedAt.Add(testLeaseTerm))
	}
	if clock.Pending() != 1 {
		t.Fatalf("pending timers = %d after renewal, want 1", clock.Pending())
	}

	// Past the original deadline but before the renewed one: the session survives.
	clock.Advance(9 * time.Second)
	requireLive(t, f.registry, h, s)

	clock.Advance(time.Second) // now equals the renewed deadline
	requireTornDown(t, f.registry, h, s)
	if clock.Pending() != 0 {
		t.Fatalf("pending timers = %d after expiry, want 0", clock.Pending())
	}
}

// TestLeaseExpiresAtExactDeadlineByTimer checks the timer path: the session survives one nanosecond
// before its deadline and is torn down at the deadline.
func TestLeaseExpiresAtExactDeadlineByTimer(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xa2)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)

	clock.Advance(testLeaseTerm - time.Nanosecond)
	requireLive(t, f.registry, h, s)

	clock.Advance(time.Nanosecond)
	requireTornDown(t, f.registry, h, s)
}

// TestLeaseExpiryAtDeadlineWithoutTimerRun checks the lazy path: once the deadline has passed, no entry
// point may see the session, even if the expiry timer has not run.
func TestLeaseExpiryAtDeadlineWithoutTimerRun(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xa3)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)

	clock.Set(sessionLease(s))
	if f.registry.Contains(h) {
		t.Fatal("session at its deadline is still visible")
	}
	requireTornDown(t, f.registry, h, s)
	if clock.Pending() != 0 {
		t.Fatalf("pending timers = %d after lazy expiry, want 0", clock.Pending())
	}
}

// TestRenewalOneNanosecondBeforeDeadlineWins checks that a renewal that reaches the registry before the
// deadline retains the session even when the expiry timer has not run.
func TestRenewalOneNanosecondBeforeDeadlineWins(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xa4)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)
	deadline := sessionLease(s)

	clock.Set(deadline.Add(-time.Nanosecond))
	again, reg, err := f.registry.Register(h, nil, testLeaseTerm)
	if err != nil || reg.created || again != s {
		t.Fatalf("renewal at deadline-1ns = created %t, err %v, same %t", reg.created, err, again == s)
	}
	if want := deadline.Add(-time.Nanosecond).Add(testLeaseTerm); !reg.leaseExpires.Equal(want) {
		t.Fatalf("renewed deadline = %s, want %s", reg.leaseExpires, want)
	}

	clock.Set(deadline) // the original deadline, now stale
	requireLive(t, f.registry, h, s)
}

// TestRenewalAtExactDeadlineLosesToExpiry checks that a PUT arriving at the deadline finds the session
// expired and creates a new one, whether or not the expiry timer ran first.
func TestRenewalAtExactDeadlineLosesToExpiry(t *testing.T) {
	for _, timerRan := range []bool{false, true} {
		name := "timer not yet run"
		if timerRan {
			name = "timer run"
		}
		t.Run(name, func(t *testing.T) {
			clock := newFakeClock()
			f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
			h := testInfoHash(0xa5)
			old := registerWithLease(t, f.registry, h, testLeaseTerm)
			deadline := sessionLease(old)
			if timerRan {
				clock.Advance(testLeaseTerm)
			} else {
				clock.Set(deadline)
			}

			fresh, reg, err := f.registry.Register(h, nil, testLeaseTerm)
			if err != nil || !reg.created {
				t.Fatalf("PUT at deadline = created %t, err %v; want a new session", reg.created, err)
			}
			if fresh == old {
				t.Fatal("PUT at deadline reused the expired session")
			}
			if want := deadline.Add(testLeaseTerm); !reg.leaseExpires.Equal(want) {
				t.Fatalf("new deadline = %s, want %s", reg.leaseExpires, want)
			}
			requireReplaced(t, old, fresh)
			requireLive(t, f.registry, h, fresh)
		})
	}
}

// TestExpiryFiresOnlyDueSessions checks that sessions expire independently, each at its own deadline,
// and that the timer follows the earliest remaining deadline.
func TestExpiryFiresOnlyDueSessions(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 4, clock)
	a := testInfoHash(0xa6)
	b := testInfoHash(0xa7)
	sa := registerWithLease(t, f.registry, a, testLeaseTerm)
	sb := registerWithLease(t, f.registry, b, 2*testLeaseTerm)

	if clock.Pending() != 1 {
		t.Fatalf("pending timers = %d with two sessions, want 1 for the earliest deadline", clock.Pending())
	}
	clock.Advance(testLeaseTerm)
	requireTornDown(t, f.registry, a, sa)
	requireLive(t, f.registry, b, sb)
	if clock.Pending() != 1 {
		t.Fatalf("pending timers = %d after first expiry, want 1", clock.Pending())
	}

	clock.Advance(testLeaseTerm)
	requireTornDown(t, f.registry, b, sb)
	if clock.Pending() != 0 || f.registry.Len() != 0 {
		t.Fatalf("pending = %d, len = %d after all expiries; want 0, 0", clock.Pending(), f.registry.Len())
	}
}

// TestSameDeadlineRaceIsDecidedByClock races a renewal against the expiry timer at the deadline. Which
// goroutine wins the lock does not decide the outcome: the renewal's own clock reading does. A renewal
// read before the deadline keeps the session; one read at or after it creates a new session, and the old
// torrent is closed. Even iterations run the renewal first and are deterministic; odd iterations race it.
func TestSameDeadlineRaceIsDecidedByClock(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	type outcome struct {
		s   *torrentSession
		reg registration
		err error
	}

	const iterations = 100
	renewed, created := 0, 0
	for i := range iterations {
		h := testInfoHash(byte(0x40 + i))
		old := registerWithLease(t, f.registry, h, testLeaseTerm)
		deadline := sessionLease(old)
		clock.Set(deadline.Add(-time.Nanosecond))

		var got outcome
		if i%2 == 0 {
			// Even iterations finish the renewal first, so the renewal's clock reading is deadline-1ns.
			s, reg, err := f.registry.Register(h, nil, testLeaseTerm)
			got = outcome{s, reg, err}
			clock.Advance(time.Nanosecond)
		} else {
			// Odd iterations race the renewal against the expiry timer. Either may win.
			done := make(chan outcome, 1)
			go func() {
				s, reg, err := f.registry.Register(h, nil, testLeaseTerm)
				done <- outcome{s, reg, err}
			}()
			clock.Advance(time.Nanosecond) // the expiry timer runs at the deadline
			got = <-done
		}
		if got.err != nil {
			t.Fatalf("iteration %d: Register: %v", i, got.err)
		}

		// The clock reading the registration used is its deadline less the lease it granted.
		readAt := got.reg.leaseExpires.Add(-testLeaseTerm)
		if readAt.Before(deadline) {
			renewed++
			if got.reg.created || got.s != old {
				t.Fatalf("iteration %d: renewal before deadline created=%t same=%t", i, got.reg.created, got.s == old)
			}
			requireLive(t, f.registry, h, old)
		} else {
			created++
			if !got.reg.created || got.s == old {
				t.Fatalf("iteration %d: registration at deadline created=%t same=%t", i, got.reg.created, got.s == old)
			}
			requireReplaced(t, old, got.s)
			requireLive(t, f.registry, h, got.s)
		}
		if !sessionLease(got.s).Equal(got.reg.leaseExpires) {
			t.Fatalf("iteration %d: session deadline does not match its registration", i)
		}
		f.registry.Drop(h)
	}
	t.Logf("%d iterations: %d renewals before the deadline, %d expiries at the deadline", iterations, renewed, created)
	if renewed < iterations/2 {
		t.Fatalf("renewals before the deadline = %d, want at least the %d sequential ones", renewed, iterations/2)
	}
	if f.registry.Len() != 0 || clock.Pending() != 0 {
		t.Fatalf("after race iterations: len %d, pending %d; want 0, 0", f.registry.Len(), clock.Pending())
	}
}

// TestExpiryReleasesStorageToPool checks that expiry closes the session's storage: unpinned pieces return
// to the pool at once, a pinned piece is freed only when its reader closes, the closed handle rejects
// writes and pins, and the freed pool admits a piece that needs all of its capacity.
func TestExpiryReleasesStorageToPool(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xa8)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)

	if _, err := testPiece(s.storage, 0, testBlock).WriteAt(pattern(testBlock, 1), 0); err != nil {
		t.Fatal(err)
	}
	pinned := testPiece(s.storage, 1, testBlock)
	if _, err := pinned.WriteAt(pattern(testBlock, 2), 0); err != nil {
		t.Fatal(err)
	}
	reader, err := pinned.NewReader()
	if err != nil {
		t.Fatal(err)
	}
	if got := f.buffer.Stats(); got.Pieces != 2 || got.UsedBytes != 2*testBlock || got.OpenTorrents != 1 {
		t.Fatalf("before expiry stats = %+v", got)
	}

	clock.Advance(testLeaseTerm)
	requireTornDown(t, f.registry, h, s)

	// The closed handle admits nothing and pins nothing.
	if _, err := testPiece(s.storage, 2, testBlock).WriteAt(pattern(testBlock, 3), 0); !errors.Is(err, errTorrentClosed) {
		t.Fatalf("write after expiry error = %v, want errTorrentClosed", err)
	}
	if _, err := testPiece(s.storage, 0, testBlock).NewReader(); !errors.Is(err, errTorrentClosed) {
		t.Fatalf("pin after expiry error = %v, want errTorrentClosed", err)
	}

	// The unpinned piece is gone; the pinned one remains until its reader closes.
	got := f.buffer.Stats()
	if got.OpenTorrents != 0 || got.Pieces != 1 || got.UsedBytes != testBlock || got.PinnedBytes != testBlock {
		t.Fatalf("after expiry stats = %+v; want only the pinned piece", got)
	}
	data := make([]byte, testBlock)
	if _, err := reader.ReadAt(data, 0); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("pinned read after expiry: %v", err)
	}
	if !bytes.Equal(data, pattern(testBlock, 2)) {
		t.Fatal("pinned data changed after expiry")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if got := f.buffer.Stats(); got.UsedBytes != 0 || got.Pieces != 0 || got.FreeBytes != got.CapacityBytes {
		t.Fatalf("after reader close stats = %+v; want an empty pool", got)
	}

	// The whole pool is available again: a new session can admit a piece spanning all four blocks.
	fresh := registerWithLease(t, f.registry, testInfoHash(0xa9), testLeaseTerm)
	if _, err := testPiece(fresh.storage, 0, 4*testBlock).WriteAt(pattern(4*testBlock, 4), 0); err != nil {
		t.Fatalf("full-pool piece after expiry: %v", err)
	}
}

// TestRegistryCloseStopsExpiryTimer checks that Close stops the expiry timer, and that a timer callback
// that runs after Close does nothing.
func TestRegistryCloseStopsExpiryTimer(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	h := testInfoHash(0xaa)
	s := registerWithLease(t, f.registry, h, testLeaseTerm)
	if clock.Pending() != 1 {
		t.Fatalf("pending timers = %d before Close, want 1", clock.Pending())
	}

	if err := f.registry.Close(); err != nil {
		t.Fatal(err)
	}
	if clock.Pending() != 0 {
		t.Fatalf("pending timers = %d after Close, want 0", clock.Pending())
	}
	requireTornDown(t, f.registry, h, s)

	// A callback already running when Close ran must find a closed registry and change nothing.
	clock.Advance(2 * testLeaseTerm)
	f.registry.onExpiryTimer()
	if clock.Pending() != 0 || f.registry.Len() != 0 {
		t.Fatalf("pending = %d, len = %d after late callback; want 0, 0", clock.Pending(), f.registry.Len())
	}
	if _, _, err := f.registry.Register(h, nil, testLeaseTerm); !errors.Is(err, errRegistryClosed) {
		t.Fatalf("Register after Close error = %v, want errRegistryClosed", err)
	}
}

// TestRealClockExpiresSessionWithoutTestClock runs the production wiring with the system clock and a real
// timer. It waits only on the torrent's close channel, under a timeout. No registry method runs until that
// channel closes, so a lazy expiry on a registry call cannot stand in for the timer. The only code that
// closes the torrent on this path is the expiry timer.
func TestRealClockExpiresSessionWithoutTestClock(t *testing.T) {
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, systemClock{})
	h := testInfoHash(0xab)
	s, _, err := f.registry.Register(h, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.torrent.Closed():
	case <-time.After(5 * time.Second):
		t.Fatal("expiry timer did not close the torrent within 5s")
	}
	requireTornDown(t, f.registry, h, s)
}

// TestControlPUTAtLeaseEndCreatesNewSession drives the control API across a renewal and an exact-deadline
// expiry. A PUT before the deadline renews the session; the next PUT at the deadline creates a new one.
func TestControlPUTAtLeaseEndCreatesNewSession(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0xb1)
	lease := time.Duration(testLeaseSeconds) * time.Second

	requireStatus(t, f.put(t, hashHex(h), testMasterBody), http.StatusCreated)
	first := mustLookup(t, f.registry, h)

	f.clock.Advance(lease - time.Second)
	requireStatus(t, f.put(t, hashHex(h), testMasterBody), http.StatusOK)
	requireLive(t, f.registry, h, first)

	f.clock.Advance(lease - time.Nanosecond) // one nanosecond short of the renewed deadline
	requireLive(t, f.registry, h, first)

	f.clock.Advance(time.Nanosecond) // the renewed deadline
	requireTornDown(t, f.registry, h, first)

	rec := f.put(t, hashHex(h), testMasterBody)
	requireStatus(t, rec, http.StatusCreated)
	resp := decodeUpsertResponse(t, rec)
	if !resp.Created || !resp.LeaseExpiresAt.Equal(f.clock.Now().Add(lease)) {
		t.Fatalf("PUT after expiry = %+v, want a new session expiring at %s", resp, f.clock.Now().Add(lease))
	}
	if mustLookup(t, f.registry, h) == first {
		t.Fatal("PUT after expiry returned the expired session")
	}
}

// TestExpiryCyclesDoNotLeakGoroutines registers and expires many sessions and requires the goroutine count
// to return to its baseline. Each session's metadata watcher must exit when its torrent closes, and the
// registry must start no goroutine of its own.
func TestExpiryCyclesDoNotLeakGoroutines(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	baseline := runtime.NumGoroutine()

	for i := range 50 {
		h := testInfoHash(byte(0x80 + i))
		s := registerWithLease(t, f.registry, h, testLeaseTerm)
		clock.Advance(testLeaseTerm)
		requireTornDown(t, f.registry, h, s)
	}

	// Exiting goroutines may take a moment to finish; poll under a bound.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > baseline {
		t.Fatalf("goroutines after 50 expiry cycles = %d, baseline %d", n, baseline)
	}
	if f.registry.Len() != 0 || clock.Pending() != 0 {
		t.Fatalf("after cycles: len %d, pending %d; want 0, 0", f.registry.Len(), clock.Pending())
	}
}
