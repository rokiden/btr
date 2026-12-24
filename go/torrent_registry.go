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
// Lock order: the registry mutex is taken before the torrent client's lock. Callbacks never take the
// registry mutex while holding the client's lock.
type torrentRegistry struct {
	mu          sync.Mutex
	client      *torrent.Client
	buffer      *pieceBuffer
	maxTorrents int
	// now is the lease clock. It is time.Now outside tests.
	now      func() time.Time
	sessions map[metainfo.Hash]*torrentSession
	closed   bool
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

// newTorrentRegistry returns a registry that holds at most maxTorrents sessions.
func newTorrentRegistry(client *torrent.Client, buffer *pieceBuffer, maxTorrents int) *torrentRegistry {
	return &torrentRegistry{
		client:      client,
		buffer:      buffer,
		maxTorrents: maxTorrents,
		now:         time.Now,
		sessions:    make(map[metainfo.Hash]*torrentSession),
	}
}

// Register creates a metadata-less session for infoHash, or updates the existing session. Trackers form
// the complete list: each call replaces the previous list, and an empty list removes all trackers. Every
// successful call grants a lease of lease from now, renewing the deadline of an existing session. An
// update keeps the session, its torrent, its storage handle, and its pieces. The returned registration
// is the state this call left behind, captured under the registry mutex.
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
	if existing, ok := r.sessions[infoHash]; ok {
		existing.torrent.ModifyTrackers(trackers)
		existing.trackers = trackers
		existing.leaseExpires = r.now().Add(lease)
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
		InfoHash:             infoHash,
		Storage:              sessionStorage{handle: handle},
		DisallowDataDownload: true,
		DisallowDataUpload:   true,
	})
	if !isNew {
		// Only the registry creates torrents, so this means the client holds a torrent the registry
		// does not own. Refuse rather than adopt it.
		handle.Close()
		return nil, registration{}, fmt.Errorf("torrent %x already exists outside the registry", infoHash)
	}
	// The default write-error handler disables data download. Writes can fail because the buffer is
	// full, which is recoverable, so the handler only logs. Scheduling and recovery belong to Step 11.
	t.SetOnWriteChunkError(func(err error) {
		log.Printf("torrent %x: storage write error (download policy unchanged): %v", infoHash, err)
	})
	t.ModifyTrackers(trackers)

	s := &torrentSession{
		registry:     r,
		infoHash:     infoHash,
		torrent:      t,
		storage:      handle,
		trackers:     trackers,
		leaseExpires: r.now().Add(lease),
	}
	r.sessions[infoHash] = s
	go r.watchMetadata(s)
	log.Printf("torrent session registered: hash=%x active=%d/%d lease=%s", infoHash, len(r.sessions), r.maxTorrents, lease)
	return s, s.registrationLocked(true, lease), nil
}

// Lookup returns the session for infoHash, if one is registered.
func (r *torrentRegistry) Lookup(infoHash metainfo.Hash) (*torrentSession, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sessions[infoHash]
	return s, ok
}

// Contains reports whether infoHash is registered.
func (r *torrentRegistry) Contains(infoHash metainfo.Hash) bool {
	_, ok := r.Lookup(infoHash)
	return ok
}

// Len returns the number of registered sessions.
func (r *torrentRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessions)
}

// Drop removes the session for infoHash, drops its torrent, and releases its unpinned pieces. It
// reports whether a session was removed. Pinned pieces are released by their last reader.
func (r *torrentRegistry) Drop(infoHash metainfo.Hash) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sessions[infoHash]
	if !ok {
		return false
	}
	r.removeLocked(s)
	return true
}

// Close drops every session and rejects later registrations. It is idempotent.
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
	return nil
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

// removeLocked unlinks s and drops its torrent. The torrent's own close also closes the storage
// handle; closing it here as well covers sessions whose storage was never opened, such as torrents
// that never received metadata. Both calls are idempotent. The caller holds the registry mutex.
func (r *torrentRegistry) removeLocked(s *torrentSession) {
	delete(r.sessions, s.infoHash)
	s.torrent.Drop()
	s.storage.Close()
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
	if r.sessions[s.infoHash] != s {
		return false
	}
	r.removeLocked(s)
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
