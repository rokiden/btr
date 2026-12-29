package main

import (
	"errors"
	"log"
	"net"
	"sync"
	"syscall"
	"time"
)

// slotClosingConn returns an accepted socket to anacrolix. Closing it releases the socket's handshake slot.
// Release is idempotent, so CompletedHandshake and connection close can both release the slot.
type slotClosingConn struct {
	net.Conn
	release func()
}

func (c *slotClosingConn) Close() error {
	c.release()
	return c.Conn.Close()
}

// admissionListener admits incoming TCP sockets to anacrolix through two handshake-slot pools: sources in
// masters use the master pool, and every other source uses the swarm pool. Classifying by source address
// before accepting keeps silent or flooding swarm sockets from taking master handshake capacity.
//
// A socket reserves its slot immediately at accept, starts its hold, and is queued for Accept. A socket whose
// pool is full is closed at accept. A queued or handed-off socket keeps its slot until anacrolix reports its
// BitTorrent handshake complete, the handed-off connection is closed, or the hold expires and closes the
// socket. The listener does not inspect handshake bytes and never creates a torrent; anacrolix refuses hashes
// it does not hold.
//
// Failure of the raw listener is terminal: Failed is closed to notify the caller, the first Accept returns the
// error, and later Accept calls wait for Close instead of spinning.
type admissionListener struct {
	raw     net.Listener
	slots   *handshakeSlots
	masters []*net.IPNet

	// ready holds admitted sockets for Accept. Each queued socket holds a slot, so ready never holds more than
	// the slot capacity. Sends still never block.
	ready chan admittedConn
	// done is closed by Close. failed is closed when the raw listener fails unexpectedly; failErr is set first.
	done    chan struct{}
	failed  chan struct{}
	failErr error
	// failReported is set when the first Accept call has returned failErr.
	failReported bool
	// wg counts the accept loop. Close waits for it.
	wg sync.WaitGroup

	mu     sync.Mutex
	closed bool
	// open holds sockets that Accept has not returned yet. Close closes them.
	open map[net.Conn]bool
}

// Backoff between retries of a transient raw accept error. The delay doubles from the minimum up to the maximum,
// and resets after a successful accept.
const (
	acceptBackoffMin = 5 * time.Millisecond
	acceptBackoffMax = time.Second
)

// admittedConn is a socket queued for Accept. raw is the key in the open map, and tok is the socket's slot.
// Accept restarts the hold on tok.
type admittedConn struct {
	raw  net.Conn
	conn net.Conn
	tok  *slotToken
}

// newAdmissionListener starts accepting on raw. The listener owns raw from here on, and Close closes it. slots
// must be the slots that the client's CompletedHandshake callback releases.
func newAdmissionListener(raw net.Listener, slots *handshakeSlots, masters []*net.IPNet) *admissionListener {
	l := &admissionListener{
		raw:     raw,
		slots:   slots,
		masters: masters,
		ready:   make(chan admittedConn, slots.capacity()),
		done:    make(chan struct{}),
		failed:  make(chan struct{}),
		open:    make(map[net.Conn]bool),
	}
	l.wg.Add(1)
	go l.acceptLoop()
	return l
}

// Accept returns the next admitted socket. After Close it returns net.ErrClosed. After a permanent raw failure,
// the first Accept returns that error and every later Accept blocks until Close, then returns net.ErrClosed. A
// caller that keeps calling Accept after an error therefore cannot spin.
//
// Accept restarts the socket's hold, so the hold counts from when anacrolix takes the socket and not from
// admission. A socket whose queue timer expired first is already closed, and Accept skips it.
func (l *admissionListener) Accept() (net.Conn, error) {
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
func (l *admissionListener) reportFailure() error {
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
func (l *admissionListener) Failed() <-chan struct{} {
	return l.failed
}

// FailErr returns the raw listener's error after Failed is closed.
func (l *admissionListener) FailErr() error {
	return l.failErr
}

// Addr returns the address of the raw listener.
func (l *admissionListener) Addr() net.Addr {
	return l.raw.Addr()
}

// Close stops accepting, releases every slot, closes every socket that Accept has not returned, and waits for the
// accept loop to finish. Sockets that Accept returned belong to anacrolix and are not closed here. Close is
// idempotent.
func (l *admissionListener) Close() error {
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
func (l *admissionListener) acceptLoop() {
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
			log.Printf("admission listener: transient accept error; retrying in %s: %v", backoff, err)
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
func (l *admissionListener) sleep(d time.Duration) bool {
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
func (l *admissionListener) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.failErr != nil {
		return
	}
	log.Printf("admission listener: raw accept failed: %v", err)
	l.failErr = err
	close(l.failed)
}

// admit reserves a slot for conn and queues it for Accept. A socket whose pool is full is closed at once.
func (l *admissionListener) admit(conn net.Conn) {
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
	l.slots.handOff(tok, remote.String())
	wrapped := &slotClosingConn{Conn: conn, release: func() { l.slots.release(tok) }}
	select {
	case l.ready <- admittedConn{raw: conn, conn: wrapped, tok: tok}:
		l.mu.Unlock()
	default:
		// Unreachable while slots bound the queue, except when expired sockets still occupy queue entries.
		delete(l.open, conn)
		l.slots.release(tok)
		l.mu.Unlock()
		log.Printf("%s: handoff queue full; closing socket", remote)
		conn.Close()
	}
}

func poolName(master bool) string {
	if master {
		return "master"
	}
	return "swarm"
}
