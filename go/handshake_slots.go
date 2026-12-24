package main

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
)

// Default pending-handshake slots per pool. The aggregate TCP pools stay below the library's 128-total
// limit. The library's 8-per-IP limit is still enforced independently, and incoming uTP bypasses these
// app pools and uses the library's limits directly.
const (
	defaultMasterHandshakeSlots = 4
	defaultSwarmHandshakeSlots  = 16
)

// handshakeHoldMargin is added to the library's handshake timeout to give the hold on a handed-off socket.
// The library releases its own pending-handshake slot when its handshake phase ends, which is at most
// HandshakesTimeout after the socket reaches it, so the hold always outlasts the library's slot.
const handshakeHoldMargin = time.Second

// handshakeSlots bounds sockets that have not yet finished the BitTorrent handshake. There are two pools:
// the master pool and the swarm pool. A slot is reserved when a socket is accepted, and it is released by the
// first of these events:
//
//   - the library reports the socket's BitTorrent handshake complete (CompletedHandshake);
//   - the connection handed to anacrolix is closed;
//   - the hold expires, which also closes the socket.
//
// A socket that the listener rejects releases its slot before it is closed. A socket handed to anacrolix keeps
// its slot through that handoff. The hold bounds how long a pre-handshake socket can keep a slot, even when the
// library never completes or closes it.
//
// The hold timers use a leaseClock, so tests can run them deterministically. Every timer is stopped when its
// slot is released.
type handshakeSlots struct {
	mu          sync.Mutex
	clock       leaseClock
	hold        time.Duration
	masterLimit int
	swarmLimit  int
	masterUse   int
	swarmUse    int
	// live holds every reserved, unreleased slot.
	live map[*slotToken]bool
	// handed holds the handed-off slots by remote address, oldest first. The library reports a completed
	// handshake by remote address, so this is how CompletedHandshake finds its slot.
	handed map[string][]*slotToken
	closed bool
}

// slotToken is one reserved slot. raw is the accepted socket, which the expiry closes. remote and timer are set
// when the socket is handed off.
type slotToken struct {
	master    bool
	raw       net.Conn
	remote    string
	handedOff bool
	timer     leaseTimer
}

// newHandshakeSlots returns slots with the given pool sizes and hold. Each pool needs at least one slot.
func newHandshakeSlots(masterLimit, swarmLimit int, hold time.Duration, clock leaseClock) (*handshakeSlots, error) {
	if masterLimit < 1 || swarmLimit < 1 {
		return nil, fmt.Errorf("handshake slots must be positive, got master=%d swarm=%d", masterLimit, swarmLimit)
	}
	if hold <= 0 {
		return nil, fmt.Errorf("handshake hold must be positive, got %s", hold)
	}
	return &handshakeSlots{
		clock:       clock,
		hold:        hold,
		masterLimit: masterLimit,
		swarmLimit:  swarmLimit,
		live:        make(map[*slotToken]bool),
		handed:      make(map[string][]*slotToken),
	}, nil
}

// capacity returns the total number of slots across both pools.
func (s *handshakeSlots) capacity() int {
	return s.masterLimit + s.swarmLimit
}

// reserve takes a slot from the pool for master, for the accepted socket conn. It fails when the pool is full or
// when the slots are closed.
func (s *handshakeSlots) reserve(master bool, conn net.Conn) (*slotToken, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false
	}
	if master {
		if s.masterUse >= s.masterLimit {
			return nil, false
		}
		s.masterUse++
	} else {
		if s.swarmUse >= s.swarmLimit {
			return nil, false
		}
		s.swarmUse++
	}
	tok := &slotToken{master: master, raw: conn}
	s.live[tok] = true
	return tok, true
}

// handOff records that tok's socket, at remote, is queued for anacrolix. While the socket is queued, a timer of the
// hold's length bounds it. accepted replaces that timer when anacrolix takes the socket.
func (s *handshakeSlots) handOff(tok *slotToken, remote string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.live[tok] || tok.handedOff {
		return
	}
	tok.handedOff = true
	tok.remote = remote
	s.handed[remote] = append(s.handed[remote], tok)
	tok.timer = s.clock.AfterFunc(s.hold, func() { s.expire(tok) })
}

// accepted restarts tok's hold at the moment anacrolix takes the socket. The library's handshake deadline starts
// then, so the hold counts from there, and queueing time cannot shorten it. It reports false if tok has already
// expired, in which case the socket is closed.
func (s *handshakeSlots) accepted(tok *slotToken) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.live[tok] {
		return false
	}
	if tok.timer != nil {
		tok.timer.Stop()
	}
	tok.timer = s.clock.AfterFunc(s.hold, func() { s.expire(tok) })
	return true
}

// release frees tok's slot if it still holds one, and stops its hold timer. It is idempotent.
func (s *handshakeSlots) release(tok *slotToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked(tok)
}

// completed releases the oldest handed-off slot for remote. The library calls it when that socket's BitTorrent
// handshake completes. A remote with no handed-off slot is ignored, such as an outgoing connection.
func (s *handshakeSlots) completed(remote string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if list := s.handed[remote]; len(list) > 0 {
		s.releaseLocked(list[0])
	}
}

// expire releases tok's slot and closes its socket, if the slot is still held. The socket is closed after the
// slot is freed, so a peer that sees the close also sees the slot freed.
func (s *handshakeSlots) expire(tok *slotToken) {
	s.mu.Lock()
	held := s.live[tok]
	if held {
		s.releaseLocked(tok)
	}
	s.mu.Unlock()
	if held {
		tok.raw.Close()
	}
}

// close releases every slot, stops every hold timer, and refuses later reservations. Sockets are not closed
// here: the listener owns them. It is idempotent.
func (s *handshakeSlots) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for tok := range s.live {
		if tok.timer != nil {
			tok.timer.Stop()
		}
	}
	s.live = make(map[*slotToken]bool)
	s.handed = make(map[string][]*slotToken)
	s.masterUse, s.swarmUse = 0, 0
}

// handedOffCount reports how many held slots belong to sockets already handed to anacrolix.
func (s *handshakeSlots) handedOffCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for tok := range s.live {
		if tok.handedOff {
			n++
		}
	}
	return n
}

// counts reports the slots in use by each pool.
func (s *handshakeSlots) counts() (master, swarm int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.masterUse, s.swarmUse
}

// releaseLocked frees tok's slot and stops its timer. It does nothing for a slot that is already free. The
// caller holds mu.
func (s *handshakeSlots) releaseLocked(tok *slotToken) {
	if !s.live[tok] {
		return
	}
	delete(s.live, tok)
	if tok.master {
		s.masterUse--
	} else {
		s.swarmUse--
	}
	if tok.handedOff {
		list := s.handed[tok.remote]
		for i, t := range list {
			if t == tok {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(s.handed, tok.remote)
		} else {
			s.handed[tok.remote] = list
		}
		if tok.timer != nil {
			tok.timer.Stop()
		}
	}
}

// attachHandshakeRelease makes the library's CompletedHandshake callback release the slot of the socket that
// completed its handshake. It keeps any callback that cfg already has.
func attachHandshakeRelease(cfg *torrent.ClientConfig, slots *handshakeSlots) {
	previous := cfg.Callbacks.CompletedHandshake
	cfg.Callbacks.CompletedHandshake = func(pc *torrent.PeerConn, infoHash torrent.InfoHash) {
		if previous != nil {
			previous(pc, infoHash)
		}
		if pc.RemoteAddr != nil {
			slots.completed(pc.RemoteAddr.String())
		}
	}
}
