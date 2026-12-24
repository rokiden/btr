package main

import (
	"bufio"
	"errors"
	"log"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// replayConn returns the bytes an inspection peeked at before anacrolix reads the connection. Closing it also
// releases the slot the socket held, so a closed handoff frees its slot at once.
type replayConn struct {
	net.Conn
	reader  *bufio.Reader
	release func()
}

func (c *replayConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *replayConn) Close() error {
	c.release()
	return c.Conn.Close()
}

// knownHashListener admits BitTorrent connections to anacrolix. A raw accept loop takes each socket and starts
// an inspection goroutine for it, so a silent peer delays only itself.
//
// Inspection decides one of two things:
//   - reject: the socket is closed and its slot released. This happens when the socket ends before it can
//     be judged, or when a complete plaintext handshake names an unregistered hash.
//   - hand off: the socket is queued for Accept, and anacrolix owns it. This includes a registered plaintext
//     handshake, a first byte other than 0x13 (possibly an MSE handshake), a 0x13 start whose protocol name
//     does not match (possibly MSE), and a 0x13 start that is still incomplete at the deadline. A handed-off
//     socket holds its slot until the library completes its handshake, closes the socket, or the hold
//     expires. The listener never creates a torrent; anacrolix still refuses unknown hashes.
//
// masters is not used for admission. It selects the pool only. The registration gate and the peer class
// policy decide what a connection may do. Failure of the raw listener is terminal: Failed is closed to notify
// the caller, the first Accept returns the error, and later Accept calls wait for Close instead of spinning.
type knownHashListener struct {
	raw        net.Listener
	registry   *torrentRegistry
	slots      *handshakeSlots
	masters    []*net.IPNet
	inspectTTL time.Duration

	// ready holds handed-off sockets for Accept. Each queued socket holds a slot, so ready never holds more than
	// the slot capacity. Sends still never block, so an inspection cannot stall on a full queue.
	ready chan admittedConn
	// done is closed by Close. failed is closed when the raw listener fails unexpectedly; failErr is set first.
	done    chan struct{}
	failed  chan struct{}
	failErr error
	// failReported is set when the first Accept call has returned failErr.
	failReported bool
	// wg counts the accept loop and every inspection. Close waits for them.
	wg sync.WaitGroup

	mu     sync.Mutex
	closed bool
	// open holds sockets that Accept has not returned yet, including those under inspection. Close closes them.
	open map[net.Conn]bool
}

// Backoff between retries of a transient raw accept error. The delay doubles from the minimum up to the maximum,
// and resets after a successful accept.
const (
	acceptBackoffMin = 5 * time.Millisecond
	acceptBackoffMax = time.Second
)

// admittedConn is a handed-off socket queued for Accept. raw is the key in the open map, and tok is the socket's
// slot. Accept restarts the hold on tok.
type admittedConn struct {
	raw  net.Conn
	conn net.Conn
	tok  *slotToken
}

type verdict int

const (
	verdictReject verdict = iota
	verdictHandoff
)

// newKnownHashListener starts accepting on raw. The listener owns raw from here on, and Close closes it. slots
// must be the slots that the client's CompletedHandshake callback releases.
func newKnownHashListener(raw net.Listener, registry *torrentRegistry, slots *handshakeSlots, masters []*net.IPNet, inspectTTL time.Duration) (*knownHashListener, error) {
	if inspectTTL <= 0 {
		return nil, errors.New("handshake inspection deadline must be positive")
	}
	l := &knownHashListener{
		raw:        raw,
		registry:   registry,
		slots:      slots,
		masters:    masters,
		inspectTTL: inspectTTL,
		ready:      make(chan admittedConn, slots.capacity()),
		done:       make(chan struct{}),
		failed:     make(chan struct{}),
		open:       make(map[net.Conn]bool),
	}
	l.wg.Add(1)
	go l.acceptLoop()
	return l, nil
}

// Accept returns the next handed-off socket. After Close it returns net.ErrClosed. After a permanent raw failure, the
// first Accept returns that error and every later Accept blocks until Close, then returns net.ErrClosed. A caller
// that keeps calling Accept after an error therefore cannot spin.
//
// Accept restarts the socket's hold, so the hold counts from when anacrolix takes the socket and not from the
// handoff. A socket whose queue timer expired first is already closed, and Accept skips it.
func (l *knownHashListener) Accept() (net.Conn, error) {
	for {
		select {
		case <-l.done:
			return nil, net.ErrClosed
		case <-l.failed:
			return nil, l.reportFailure()
		default:
		}
		select {
		case a := <-l.ready:
			l.mu.Lock()
			if l.closed {
				l.mu.Unlock()
				a.conn.Close()
				return nil, net.ErrClosed
			}
			if l.failErr != nil {
				// After a permanent failure, queued sockets stay in the open map, and Close closes them.
				l.mu.Unlock()
				continue
			}
			delete(l.open, a.raw)
			l.mu.Unlock()
			if !l.slots.accepted(a.tok) {
				continue
			}
			return a.conn, nil
		case <-l.done:
			return nil, net.ErrClosed
		case <-l.failed:
			return nil, l.reportFailure()
		}
	}
}

// reportFailure returns the permanent failure to the first caller only. Later callers block until Close and then
// receive net.ErrClosed.
func (l *knownHashListener) reportFailure() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return net.ErrClosed
	}
	first := !l.failReported
	l.failReported = true
	err := l.failErr
	l.mu.Unlock()
	if first {
		return err
	}
	<-l.done
	return net.ErrClosed
}

// Failed is closed when the raw listener fails unexpectedly. FailErr then returns that error.
func (l *knownHashListener) Failed() <-chan struct{} {
	return l.failed
}

// FailErr returns the raw listener's error after Failed is closed.
func (l *knownHashListener) FailErr() error {
	return l.failErr
}

// Addr returns the address of the raw listener.
func (l *knownHashListener) Addr() net.Addr {
	return l.raw.Addr()
}

// Close stops accepting, releases every slot, closes every socket that Accept has not returned, and waits for
// the accept loop and the inspections to finish. Sockets that Accept returned belong to anacrolix and are not
// closed here. Close is idempotent and returns promptly even when inspections are waiting on their deadlines.
func (l *knownHashListener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		l.wg.Wait()
		return nil
	}
	l.closed = true
	close(l.done)
	open := make([]net.Conn, 0, len(l.open))
	for c := range l.open {
		open = append(open, c)
	}
	l.open = make(map[net.Conn]bool)
	l.mu.Unlock()

	l.slots.close()
	err := l.raw.Close()
	if errors.Is(err, net.ErrClosed) {
		err = nil
	}
	for _, c := range open {
		c.Close()
	}
	l.wg.Wait()
	return err
}

// acceptLoop takes raw sockets until the raw listener is closed or fails permanently. A transient error, such as
// descriptor exhaustion, is retried after a backoff. Any other error is permanent: it ends the loop and is reported
// through Failed.
func (l *knownHashListener) acceptLoop() {
	defer l.wg.Done()
	backoff := acceptBackoffMin
	for {
		conn, err := l.raw.Accept()
		if err != nil {
			select {
			case <-l.done:
				return // Close closed the raw listener.
			default:
			}
			if !transientAcceptError(err) {
				l.fail(err)
				return
			}
			log.Printf("handshake listener: transient accept error; retrying in %s: %v", backoff, err)
			if !l.sleep(backoff) {
				return
			}
			backoff = min(2*backoff, acceptBackoffMax)
			continue
		}
		backoff = acceptBackoffMin
		l.admit(conn)
	}
}

// sleep waits for d, or until Close. It reports whether the full wait finished.
func (l *knownHashListener) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-l.done:
		return false
	}
}

// transientAcceptError reports whether a raw accept error comes from resource pressure or an aborted connection,
// so that a later accept can succeed. Every other error is permanent.
func transientAcceptError(err error) bool {
	for _, errno := range []syscall.Errno{
		syscall.EMFILE,
		syscall.ENFILE,
		syscall.ENOBUFS,
		syscall.ENOMEM,
		syscall.ECONNABORTED,
		syscall.EINTR,
	} {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}

// fail makes a raw accept error terminal. It does nothing after Close, or after an earlier failure.
func (l *knownHashListener) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.failErr != nil {
		return
	}
	log.Printf("handshake listener: raw accept failed: %v", err)
	l.failErr = err
	close(l.failed)
}

// admit reserves a slot for conn and starts its inspection. A socket whose pool is full is closed at once.
func (l *knownHashListener) admit(conn net.Conn) {
	remote := conn.RemoteAddr()
	master := remoteInNetworks(remote, l.masters)
	log.Printf("tcp accepted: remote=%s local=%s master_pool=%t", remote, conn.LocalAddr(), master)

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		conn.Close()
		return
	}
	tok, ok := l.slots.reserve(master, conn)
	if !ok {
		l.mu.Unlock()
		log.Printf("%s: closing excess handshake socket: %s pool full", remote, poolName(master))
		conn.Close()
		return
	}
	l.open[conn] = true
	l.wg.Add(1)
	l.mu.Unlock()

	go l.inspect(conn, tok)
}

// inspect judges conn and either rejects it or hands it off.
func (l *knownHashListener) inspect(conn net.Conn, tok *slotToken) {
	defer l.wg.Done()
	result, admitted := l.inspectHandshake(conn, tok)
	if result == verdictReject {
		l.slots.release(tok)
		conn.Close()
		l.mu.Lock()
		delete(l.open, conn)
		l.mu.Unlock()
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		l.slots.release(tok)
		conn.Close()
		return
	}
	l.slots.handOff(tok, conn.RemoteAddr().String())
	select {
	case l.ready <- admittedConn{raw: conn, conn: admitted, tok: tok}:
	default:
		// Unreachable while the slots bound the queue. Failing closed keeps inspections from ever blocking.
		log.Printf("%s: handoff queue full; closing socket", conn.RemoteAddr())
		l.slots.release(tok)
		conn.Close()
		delete(l.open, conn)
	}
}

// inspectHandshake reads the first bytes of conn under the inspection deadline and returns the verdict. On
// verdictHandoff it also returns the connection to hand to anacrolix. The caller closes a rejected socket.
func (l *knownHashListener) inspectHandshake(conn net.Conn, tok *slotToken) (verdict, net.Conn) {
	remote := conn.RemoteAddr().String()
	if err := conn.SetReadDeadline(time.Now().Add(l.inspectTTL)); err != nil {
		log.Printf("%s: set inspection deadline: %v", remote, err)
		return verdictReject, nil
	}

	reader := bufio.NewReaderSize(conn, 4096)
	first, err := reader.Peek(1)
	if err != nil {
		log.Printf("%s: no initial byte before the inspection deadline or close: %v", remote, err)
		return verdictReject, nil
	}
	log.Printf("%s: initial peer byte=0x%02x", remote, first[0])

	if first[0] == protocolLen {
		handshake, err := reader.Peek(handshakeLen)
		switch {
		case err == nil:
			if string(handshake[1:1+protocolLen]) == protocolName {
				var infoHash metainfo.Hash
				copy(infoHash[:], handshake[infoHashStart:infoHashEnd])
				if !l.registry.Contains(infoHash) {
					log.Printf("%s: rejecting handshake for unregistered torrent %x", remote, infoHash)
					return verdictReject, nil
				}
				log.Printf("plaintext handshake parsed: remote=%s info_hash=%x peer_id=%x reserved=%x",
					remote,
					infoHash,
					handshake[peerIDStart:peerIDEnd],
					handshake[20:28],
				)
			} else {
				// A random MSE key can begin with 0x13, so this may be encryption. Anacrolix decides.
				log.Printf("%s: 0x13 start without the BitTorrent protocol name; passing connection to torrent client (possible MSE)", remote)
			}
		case isTimeout(err):
			log.Printf("%s: incomplete 0x13 candidate at the inspection deadline; passing connection to torrent client", remote)
		default:
			log.Printf("%s: candidate ended before the handshake was complete: %v", remote, err)
			return verdictReject, nil
		}
	} else {
		log.Printf("%s: non-plaintext first byte %02x; passing connection to torrent client", remote, first[0])
	}

	// The library sets its own handshake deadline when it takes the socket, so clear the inspection deadline.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		log.Printf("%s: clear inspection deadline: %v", remote, err)
		return verdictReject, nil
	}
	log.Printf("handoff to anacrolix: remote=%s buffered=%d", remote, reader.Buffered())
	return verdictHandoff, &replayConn{
		Conn:    conn,
		reader:  reader,
		release: func() { l.slots.release(tok) },
	}
}

// isTimeout reports whether err is a network timeout, such as an expired read deadline.
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func poolName(master bool) string {
	if master {
		return "master"
	}
	return "swarm"
}
