package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/url"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

var (
	errRegistryClosed  = errors.New("torrent registry is closed")
	errTooManyTorrents = errors.New("active torrent limit reached")
)

// torrentRegistry is the only code path that creates torrents. A session is keyed by a validated v1
// info hash, starts without metadata, and stores its pieces in the shared piece buffer through a
// retained handle. Peer handshakes may only look sessions up; they never create them.
//
// Leases are enforced by the registry. A session expires once now is at or after its leaseExpires.
// Every entry point expires due sessions under mu before it reads or changes session state, so renewal
// and expiry are serialized: a renewal that takes mu before the deadline keeps the session, and one that
// takes mu at or after it finds the session gone. A single timer, armed for the earliest deadline,
// tears down sessions that no call touches. The registry starts no goroutine of its own.
//
// Lock order: the registry mutex is taken before the scheduler mutex and the torrent client's lock.
// Scheduler completion callbacks call back into the registry only after releasing the scheduler mutex.
// Callbacks never take the registry mutex while holding the client's lock.
type torrentRegistry struct {
	mu          sync.Mutex
	client      *torrent.Client
	buffer      *pieceBuffer
	maxTorrents int
	// clock supplies the lease time and the expiry timer. It is systemClock outside tests.
	clock    leaseClock
	sessions map[metainfo.Hash]*torrentSession
	// expiredLeases counts leases torn down by expiry, not sessions removed by Drop or Close.
	expiredLeases uint64
	// expiry is the armed timer for the earliest deadline, or nil when no session has a deadline.
	expiry leaseTimer
	// scheduler gates downloads from master demand and buffer capacity. Tests that exercise only the
	// registry may leave it nil; the app always installs one before registering sessions.
	scheduler *demandScheduler
	closed    bool
}

// registration is the session state that one successful Register call produced. It is captured under
// the registry mutex, so it never mixes the tracker list or deadline of different calls.
type registration struct {
	created      bool
	trackers     [][]string
	lease        time.Duration
	leaseExpires time.Time
}

// torrentSession is one registered torrent. infoHash, torrent, and storage are fixed for its lifetime.
// trackers and leaseExpires are guarded by the registry mutex.
type torrentSession struct {
	registry     *torrentRegistry
	infoHash     metainfo.Hash
	torrent      *torrent.Torrent
	storage      *bufferTorrent
	trackers     [][]string
	leaseExpires time.Time
}

// setScheduler attaches a demand scheduler to the registry and its existing sessions. It is called
// once at app startup before the API serves requests.
func (r *torrentRegistry) setScheduler(scheduler *demandScheduler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scheduler = scheduler
	if scheduler == nil {
		return
	}
	scheduler.setOnSessionComplete(func(s *torrentSession) { r.dropCompletedSession(s) })
	scheduler.setOnSessionFailure(func(s *torrentSession, err error) { r.dropFailedSession(s, err) })
	for _, s := range r.sessions {
		scheduler.addSession(s)
	}
}

// newTorrentRegistry returns a registry that holds at most maxTorrents sessions, on the system clock.
func newTorrentRegistry(client *torrent.Client, buffer *pieceBuffer, maxTorrents int) *torrentRegistry {
	return &torrentRegistry{
		client:      client,
		buffer:      buffer,
		maxTorrents: maxTorrents,
		clock:       systemClock{},
		sessions:    make(map[metainfo.Hash]*torrentSession),
	}
}

// Register creates a metadata-less session for infoHash, or updates the existing session. Trackers form
// the complete list: each call replaces the previous list, and an empty list removes all trackers. Every
// successful call grants a lease of lease from now, renewing the deadline of an existing session. An
// update keeps the session, its torrent, its storage handle, and its pieces. A session whose deadline has
// passed is expired first, so the call then creates a new session. The returned registration is the state
// this call left behind, captured under the registry mutex.
func (r *torrentRegistry) Register(infoHash metainfo.Hash, trackers [][]string, lease time.Duration) (*torrentSession, registration, error) {
	// The zero hash is not a valid torrent. The client panics on it, so reject it before any
	// resource is acquired.
	if infoHash.IsZero() {
		return nil, registration{}, errors.New("info hash must not be all zero")
	}
	if lease <= 0 {
		return nil, registration{}, fmt.Errorf("lease must be positive, got %s", lease)
	}
	if err := validateTrackers(trackers); err != nil {
		return nil, registration{}, err
	}
	trackers = cloneTrackers(trackers)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, registration{}, errRegistryClosed
	}
	scheduler := r.scheduler
	now := r.syncLocked()
	if existing, ok := r.sessions[infoHash]; ok {
		existing.torrent.ModifyTrackers(trackers)
		existing.trackers = trackers
		existing.leaseExpires = now.Add(lease)
		r.armLocked(now)
		return existing, existing.registrationLocked(false, lease), nil
	}
	if len(r.sessions) >= r.maxTorrents {
		return nil, registration{}, fmt.Errorf("%w: %d of %d in use", errTooManyTorrents, len(r.sessions), r.maxTorrents)
	}

	handle, err := r.buffer.openTorrent()
	if err != nil {
		return nil, registration{}, err
	}
	t, isNew := r.client.AddTorrentOpt(torrent.AddTorrentOpts{
		InfoHash: infoHash,
		Storage:  sessionStorage{handle: handle},
		// Uploads are governed by the peer class policy, so the torrent does not disable them.
		DisallowDataDownload: true,
	})
	if !isNew {
		// Only the registry creates torrents, so this means the client holds a torrent the registry
		// does not own. Refuse rather than adopt it.
		handle.Close()
		return nil, registration{}, fmt.Errorf("torrent %x already exists outside the registry", infoHash)
	}
	// The default write-error handler disables data download. Writes can fail because the buffer is
	// full or because the scheduler paused/cancelled a piece, which are recoverable. The handler only
	// logs and wakes the scheduler; it never calls library methods.
	t.SetOnWriteChunkError(func(err error) {
		if !errors.Is(err, errPieceBlocked) {
			log.Printf("torrent %x: storage write error (download policy unchanged): %v", infoHash, err)
		}
		if scheduler != nil {
			scheduler.wake()
		}
	})
	t.ModifyTrackers(trackers)

	s := &torrentSession{
		registry:     r,
		infoHash:     infoHash,
		torrent:      t,
		storage:      handle,
		trackers:     trackers,
		leaseExpires: now.Add(lease),
	}
	r.sessions[infoHash] = s
	if scheduler != nil {
		scheduler.addSession(s)
	}
	r.armLocked(now)
	go r.watchMetadata(s)
	log.Printf("torrent session registered: hash=%x active=%d/%d lease=%s", infoHash, len(r.sessions), r.maxTorrents, lease)
	return s, s.registrationLocked(true, lease), nil
}

// Lookup returns the session for infoHash, if one is registered and its lease has not ended.
func (r *torrentRegistry) Lookup(infoHash metainfo.Hash) (*torrentSession, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncLocked()
	s, ok := r.sessions[infoHash]
	return s, ok
}

// leaseMetrics returns the number of active sessions and the number of expired leases. It
// enforces due expirations first, like every other registry entry point.
func (r *torrentRegistry) leaseMetrics() (active int, expired uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncLocked()
	return len(r.sessions), r.expiredLeases
}

// Contains reports whether infoHash is registered.
func (r *torrentRegistry) Contains(infoHash metainfo.Hash) bool {
	_, ok := r.Lookup(infoHash)
	return ok
}

// Len returns the number of sessions whose leases have not ended.
func (r *torrentRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncLocked()
	return len(r.sessions)
}

// Drop removes the session for infoHash, drops its torrent, and releases its unpinned pieces. It
// reports whether a session was removed. Pinned pieces are released by their last reader.
func (r *torrentRegistry) Drop(infoHash metainfo.Hash) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.syncLocked()
	s, ok := r.sessions[infoHash]
	if !ok {
		return false
	}
	r.removeLocked(s)
	r.armLocked(now)
	return true
}

// dropCompletedSession drops s after the scheduler observed that every connected master has every
// piece. It verifies that s is still the registered session for its hash, so a stale completion
// callback cannot remove an expiry replacement or a later PUT's new session. A completion drop is not
// a lease expiry, so expiredLeases is not incremented. It reports whether s was dropped.
func (r *torrentRegistry) dropCompletedSession(s *torrentSession) bool {
	if s == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.syncLocked()
	if r.closed || r.sessions[s.infoHash] != s {
		return false
	}
	log.Printf("torrent session complete: hash=%x; dropping session", s.infoHash)
	r.removeLocked(s)
	r.armLocked(now)
	return true
}

// dropFailedSession drops s after its storage reported a non-retryable retirement I/O failure. It
// verifies that s is still the registered session for its hash, so a stale failure callback cannot
// remove an expiry replacement or a later PUT's new session. The failure is not a lease expiry, so
// expiredLeases is not incremented. It reports whether s was dropped.
func (r *torrentRegistry) dropFailedSession(s *torrentSession, cause error) bool {
	if s == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.syncLocked()
	if r.closed || r.sessions[s.infoHash] != s {
		return false
	}
	log.Printf("torrent session storage failure: hash=%x: %v; dropping session", s.infoHash, cause)
	r.removeLocked(s)
	r.armLocked(now)
	return true
}

// Close drops every session, stops the expiry timer, and rejects later registrations. It is idempotent.
// A timer callback that is already running finds the registry closed and does nothing.
func (r *torrentRegistry) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	for _, s := range r.sessions {
		r.removeLocked(s)
	}
	r.armLocked(r.clock.Now())
	return nil
}

// syncLocked expires every session whose deadline has passed and returns the current time. Every
// entry point calls it under the registry mutex before it reads or changes session state. The caller
// holds the mutex.
func (r *torrentRegistry) syncLocked() time.Time {
	now := r.clock.Now()
	if r.expireDueLocked(now) > 0 {
		r.armLocked(now)
	}
	return now
}

// expireDueLocked tears down every session whose deadline is at or before now, and returns how many it
// removed. A session at its exact deadline has expired: renewal wins only strictly before it. The caller
// holds the mutex and re-arms the expiry timer if the count is positive.
func (r *torrentRegistry) expireDueLocked(now time.Time) int {
	expired := 0
	for _, s := range r.sessions {
		if now.Before(s.leaseExpires) {
			continue
		}
		log.Printf("torrent session lease expired: hash=%x deadline=%s",
			s.infoHash, s.leaseExpires.UTC().Format(time.RFC3339Nano))
		r.removeLocked(s)
		r.expiredLeases++
		expired++
	}
	return expired
}

// armLocked replaces the expiry timer with one for the earliest remaining deadline. It stops the timer
// when no session has a deadline or the registry is closed. The caller holds the mutex.
func (r *torrentRegistry) armLocked(now time.Time) {
	if r.expiry != nil {
		r.expiry.Stop()
		r.expiry = nil
	}
	if r.closed || len(r.sessions) == 0 {
		return
	}
	var next time.Time
	for _, s := range r.sessions {
		if next.IsZero() || s.leaseExpires.Before(next) {
			next = s.leaseExpires
		}
	}
	r.expiry = r.clock.AfterFunc(next.Sub(now), r.onExpiryTimer)
}

// onExpiryTimer is the expiry timer's callback. It tears down the sessions that are due and re-arms
// for the next deadline. A callback from a timer that was replaced after it fired is harmless: it
// makes the same decisions under the same lock.
func (r *torrentRegistry) onExpiryTimer() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	now := r.clock.Now()
	r.expireDueLocked(now)
	r.armLocked(now)
}

// Trackers returns a copy of the session's current tracker list.
func (s *torrentSession) Trackers() [][]string {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return cloneTrackers(s.trackers)
}

// registrationLocked returns the registration that the current state of s represents. The caller holds
// the registry mutex.
func (s *torrentSession) registrationLocked(created bool, lease time.Duration) registration {
	return registration{
		created:      created,
		trackers:     cloneTrackers(s.trackers),
		lease:        lease,
		leaseExpires: s.leaseExpires,
	}
}

// removeLocked unlinks s and tears it down. torrent.Drop closes the torrent's peer connections, stops
// further piece requests, and, when trackers are enabled, asks the tracker to send a stopped announce. It
// also closes the storage handle, which returns the session's unpinned pieces to the pool. Pinned
// pieces stay until their last reader closes. The storage close is repeated here because a torrent
// that never received metadata may not have opened its storage. Both calls are idempotent. The caller
// holds the registry mutex and re-arms the expiry timer.
func (r *torrentRegistry) removeLocked(s *torrentSession) {
	delete(r.sessions, s.infoHash)
	if r.scheduler != nil {
		r.scheduler.removeSession(s)
	}
	s.torrent.Drop()
	if err := s.storage.Close(); err != nil {
		log.Printf("torrent %x: release storage on drop: %v", s.infoHash, err)
	}
}

// watchMetadata enforces the piece-length limit once metadata is known. Before that the length is
// unknown, so there is nothing to check. The session ends when its torrent closes.
func (r *torrentRegistry) watchMetadata(s *torrentSession) {
	select {
	case <-s.torrent.GotInfo():
		r.enforcePieceLength(s)
	case <-s.torrent.Closed():
	}
}

// enforcePieceLength drops s if one of its pieces cannot fit in the buffer, which would otherwise
// fail every admission. It reports whether s was dropped.
func (r *torrentRegistry) enforcePieceLength(s *torrentSession) bool {
	info := s.torrent.Info()
	if info == nil || info.PieceLength <= r.buffer.capacityBytes {
		return false
	}
	log.Printf("torrent %x rejected: piece length %d exceeds buffer capacity %d", s.infoHash, info.PieceLength, r.buffer.capacityBytes)
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.syncLocked()
	if r.sessions[s.infoHash] != s {
		return false
	}
	r.removeLocked(s)
	r.armLocked(now)
	return true
}

// sessionStorage attaches a handle that already exists to a torrent. The library calls OpenTorrent
// when metadata arrives, so the handle exists from registration and the session can release its
// pieces even before that.
type sessionStorage struct {
	handle *bufferTorrent
}

var _ storage.ClientImpl = sessionStorage{}

func (s sessionStorage) OpenTorrent(context.Context, *metainfo.Info, metainfo.Hash) (storage.TorrentImpl, error) {
	return s.handle.Impl(), nil
}

// parseV1InfoHash validates a 40-character hex SHA-1 info hash. Case is not significant. Hashes of
// other lengths (such as BEP 52 v2 hashes) and the all-zero hash are rejected.
func parseV1InfoHash(s string) (metainfo.Hash, error) {
	var h metainfo.Hash
	if len(s) != 2*len(h) {
		return h, fmt.Errorf("info hash must be %d hex characters, got %d", 2*len(h), len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return h, fmt.Errorf("info hash is not hex: %w", err)
	}
	copy(h[:], b)
	if h.IsZero() {
		return h, errors.New("info hash must not be all zero")
	}
	return h, nil
}

// validateTrackers accepts HTTP(S) and UDP tracker URLs. Empty tiers are allowed.
func validateTrackers(tiers [][]string) error {
	for _, tier := range tiers {
		for _, raw := range tier {
			u, err := url.Parse(raw)
			if err != nil {
				return fmt.Errorf("tracker %q: %w", raw, err)
			}
			switch u.Scheme {
			case "http", "https", "udp":
			default:
				return fmt.Errorf("tracker %q: unsupported scheme %q", raw, u.Scheme)
			}
			if u.Host == "" {
				return fmt.Errorf("tracker %q: missing host", raw)
			}
			if u.User != nil {
				return errors.New("tracker URL userinfo is not supported")
			}
		}
	}
	return nil
}

func cloneTrackers(tiers [][]string) [][]string {
	if tiers == nil {
		return nil
	}
	out := make([][]string, len(tiers))
	for i, tier := range tiers {
		out[i] = append([]string(nil), tier...)
	}
	return out
}
