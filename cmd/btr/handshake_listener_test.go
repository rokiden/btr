package main

import (
	"bytes"
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/mse"
)

// gateOptions configures newGate. Zero fields take production values: the default pool sizes, a 5 s
// handshake timeout, a hold of timeout plus handshakeHoldMargin, the system clock, a loopback raw listener,
// and a 16-block buffer.
type gateOptions struct {
	masterSlots, swarmSlots int
	timeout, hold           time.Duration
	clock                   leaseClock
	raw                     net.Listener
	blocks                  int
	configure               func(*torrent.ClientConfig)
	// noConsumer leaves the listener out of the client, so the test calls Accept itself.
	noConsumer bool
}

// gate is the production handshake gate built with test options: the slots, a client whose CompletedHandshake
// releases them, a registry, and the listener. It registers no hash.
type gate struct {
	addr     *net.TCPAddr
	client   *torrent.Client
	registry *torrentRegistry
	slots    *handshakeSlots
	listener *knownHashListener
}

// newGate builds a gate and registers its cleanup. Cleanup runs the production shutdown order: registry, client,
// listener, buffer.
func newGate(t *testing.T, o gateOptions) *gate {
	t.Helper()
	if o.masterSlots == 0 {
		o.masterSlots = defaultMasterHandshakeSlots
	}
	if o.swarmSlots == 0 {
		o.swarmSlots = defaultSwarmHandshakeSlots
	}
	if o.timeout == 0 {
		o.timeout = 5 * time.Second
	}
	if o.hold == 0 {
		o.hold = o.timeout + handshakeHoldMargin
	}
	if o.clock == nil {
		o.clock = systemClock{}
	}
	if o.blocks == 0 {
		o.blocks = 16
	}
	raw := o.raw
	if raw == nil {
		l, err := net.Listen("tcp", testMasterIP+":0")
		if err != nil {
			t.Fatal(err)
		}
		raw = l
	}

	buffer := newTestPieceBuffer(t, o.blocks)
	slots, err := newHandshakeSlots(o.masterSlots, o.swarmSlots, o.hold, o.clock)
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	cfg := newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
	cfg.HandshakesTimeout = o.timeout
	attachHandshakeRelease(cfg, slots)
	if o.configure != nil {
		o.configure(cfg)
	}
	client, err := torrent.NewClient(cfg)
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	registry := newTorrentRegistry(client, buffer, 4)
	listener, err := newKnownHashListener(raw, registry, slots, testMasters(t), o.timeout)
	if err != nil {
		t.Fatal(err)
	}
	if !o.noConsumer {
		client.AddListener(listener)
	}
	t.Cleanup(func() {
		registry.Close()
		client.Close()
		listener.Close()
		buffer.Close()
	})
	return &gate{
		addr:     raw.Addr().(*net.TCPAddr),
		client:   client,
		registry: registry,
		slots:    slots,
		listener: listener,
	}
}

// registerTestHash registers the hash used by the admission tests and returns it.
func (g *gate) registerTestHash(t *testing.T) [20]byte {
	t.Helper()
	h := testInfoHash(0x77)
	if _, _, err := g.registry.Register(h, nil, testLeaseDuration); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return h
}

// dialFrom connects from localIP to addr and sends nothing. The socket is silent until the test closes it.
func dialFrom(t *testing.T, addr *net.TCPAddr, localIP string) net.Conn {
	t.Helper()
	d := net.Dialer{Timeout: 2 * time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(localIP)}}
	conn, err := d.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("dial from %s: %v", localIP, err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// closedWithin reports whether the relay closed conn, meaning EOF or an error other than a timeout, within d.
func closedWithin(conn net.Conn, d time.Duration) bool {
	if err := conn.SetReadDeadline(time.Now().Add(d)); err != nil {
		return false
	}
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		return false
	}
	var ne net.Error
	return !(errors.As(err, &ne) && ne.Timeout())
}

// requireClosedByPeer fails unless the relay closes conn within d.
func requireClosedByPeer(t *testing.T, conn net.Conn, d time.Duration, what string) {
	t.Helper()
	if !closedWithin(conn, d) {
		t.Fatalf("%s: socket still open after %s", what, d)
	}
}

// requireStillOpen fails if the relay closes conn within d. A silent open socket only times out.
func requireStillOpen(t *testing.T, conn net.Conn, d time.Duration, what string) {
	t.Helper()
	if closedWithin(conn, d) {
		t.Fatalf("%s: relay closed the socket", what)
	}
}

// plaintextHandshake returns a 68-byte BitTorrent handshake for infoHash with the protocol name intact.
func plaintextHandshake(infoHash [20]byte) []byte {
	hs := make([]byte, handshakeLen)
	hs[0] = protocolLen
	copy(hs[1:1+protocolLen], protocolName)
	copy(hs[infoHashStart:infoHashEnd], infoHash[:])
	copy(hs[peerIDStart:peerIDEnd], "-BTRTEST-00000000002")
	return hs
}

// receiveWithin runs f in its own goroutine and fails if it does not return within d.
func receiveWithin[T any](t *testing.T, d time.Duration, what string, f func() T) T {
	t.Helper()
	ch := make(chan T, 1)
	go func() { ch <- f() }()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("%s did not return within %s", what, d)
		var zero T
		return zero
	}
}

// TestSilentPublicPeersDoNotDelayRegisteredMaster checks that silent swarm sockets cannot delay a master. Two
// silent public sockets hold the whole swarm pool for the 5 s handshake timeout. A third public socket is closed
// at once. A registered master handshake still gets its answer within a second.
func TestSilentPublicPeersDoNotDelayRegisteredMaster(t *testing.T) {
	g := newGate(t, gateOptions{masterSlots: 1, swarmSlots: 2})
	hash := g.registerTestHash(t)
	dialFrom(t, g.addr, testPublicIP)
	dialFrom(t, g.addr, testPublicIP)
	waitFor(t, "two silent public sockets to hold the swarm pool", func() bool {
		_, swarm := g.slots.counts()
		return swarm == 2
	})

	excess := dialFrom(t, g.addr, testPublicIP)
	requireClosedByPeer(t, excess, time.Second, "excess swarm socket")
	if _, swarm := g.slots.counts(); swarm != 2 {
		t.Fatalf("swarm pool holds %d sockets, want 2", swarm)
	}

	master := dialRawPeer(t, g.addr, testMasterIP, hash, false)
	master.awaitHandshakeWithin(time.Second)

	// The silent public sockets are inside their 5 s deadline, so they still hold swarm slots.
	if _, swarm := g.slots.counts(); swarm != 2 {
		t.Fatalf("after the master handshake the swarm pool holds %d sockets, want 2", swarm)
	}
}

// TestExcessMasterSocketsAreClosed checks the master pool's cap. A silent master-allowlisted socket holds the
// only master slot, so a second one is closed at once and the pool stays at one.
func TestExcessMasterSocketsAreClosed(t *testing.T) {
	g := newGate(t, gateOptions{masterSlots: 1, swarmSlots: 2})
	dialFrom(t, g.addr, testMasterIP)
	waitFor(t, "silent master socket to hold the master pool", func() bool {
		master, _ := g.slots.counts()
		return master == 1
	})

	excess := dialFrom(t, g.addr, testMasterIP)
	requireClosedByPeer(t, excess, time.Second, "excess master socket")
	if master, _ := g.slots.counts(); master != 1 {
		t.Fatalf("master pool holds %d sockets, want 1", master)
	}
}

// TestCloseCompletesPromptlyWithLongDeadlines checks that Close does not wait for inspection deadlines. The
// deadline is 5 s, and pending sockets are silent, partial 0x13, and master. Close returns in under a second,
// closes every pending socket, releases both pools, and makes Accept fail.
func TestCloseCompletesPromptlyWithLongDeadlines(t *testing.T) {
	g := newGate(t, gateOptions{timeout: 5 * time.Second, masterSlots: 1, swarmSlots: 2})
	silent := dialFrom(t, g.addr, testPublicIP)
	partial := dialFrom(t, g.addr, testPublicIP)
	if _, err := partial.Write(append([]byte{protocolLen}, protocolName[:10]...)); err != nil {
		t.Fatal(err)
	}
	master := dialFrom(t, g.addr, testMasterIP)
	waitFor(t, "silent sockets to hold both pools", func() bool {
		masterUse, swarmUse := g.slots.counts()
		return masterUse == 1 && swarmUse == 2
	})

	start := time.Now()
	if err := g.listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("Close took %s, want under 1s", elapsed)
	}
	for _, c := range []struct {
		conn net.Conn
		what string
	}{{silent, "silent public socket"}, {partial, "partial 0x13 socket"}, {master, "master socket"}} {
		requireClosedByPeer(t, c.conn, time.Second, c.what+" after Close")
	}
	if masterUse, swarmUse := g.slots.counts(); masterUse != 0 || swarmUse != 0 {
		t.Fatalf("pools hold %d master and %d swarm sockets after Close, want none", masterUse, swarmUse)
	}
	if _, err := g.listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
	}
	if err := g.listener.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
}

// TestHandedOffSocketHoldsSlotUntilCallbackOrHold checks slot lifetime on the fake clock. A handed-off socket
// keeps its slot until the hold expires, which then also closes the socket. A socket whose handshake completes
// releases its slot at once and stays open.
func TestHandedOffSocketHoldsSlotUntilCallbackOrHold(t *testing.T) {
	clock := newFakeClock()
	const hold = 300 * time.Millisecond
	g := newGate(t, gateOptions{clock: clock, hold: hold, noConsumer: true})

	expires := dialFrom(t, g.addr, testPublicIP)
	if _, err := expires.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "first socket handed off", func() bool { return g.slots.handedOffCount() == 1 })
	clock.Advance(hold - time.Millisecond)
	if _, swarm := g.slots.counts(); swarm != 1 {
		t.Fatalf("slot released %s early: swarm pool holds %d", time.Millisecond, swarm)
	}
	clock.Advance(time.Millisecond)
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("hold expired but swarm pool holds %d", swarm)
	}
	requireClosedByPeer(t, expires, time.Second, "socket whose hold expired")

	completes := dialFrom(t, g.addr, testPublicIP)
	if _, err := completes.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "second socket handed off", func() bool { return g.slots.handedOffCount() == 1 })
	g.slots.completed(completes.LocalAddr().String())
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("handshake callback left %d swarm slots held", swarm)
	}
	clock.Advance(hold)
	requireStillOpen(t, completes, 100*time.Millisecond, "socket whose handshake completed")
}

// TestRejectedPlaintextReleasesSlotBeforeClose checks that an unregistered complete plaintext handshake frees its
// slot before the socket closes, so a peer that sees the close also sees the slot free.
func TestRejectedPlaintextReleasesSlotBeforeClose(t *testing.T) {
	g := newGate(t, gateOptions{noConsumer: true})
	g.registerTestHash(t)
	unknown := testInfoHash(0x88)

	peer := dialFrom(t, g.addr, testPublicIP)
	if _, err := peer.Write(plaintextHandshake(unknown)); err != nil {
		t.Fatal(err)
	}
	requireClosedByPeer(t, peer, time.Second, "unregistered handshake")
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("rejected handshake left %d swarm slots held", swarm)
	}
	if _, ok := g.client.Torrent(unknown); ok {
		t.Fatal("unregistered handshake created a torrent")
	}
}

// TestIncompleteCandidateExpires checks the inspection deadline. A silent socket is closed at the deadline and
// frees its slot first. A 0x13 candidate that is still partial at the deadline is handed to anacrolix, and it
// keeps its slot until the hold expires, which then closes it.
func TestIncompleteCandidateExpires(t *testing.T) {
	clock := newFakeClock()
	const hold = 300 * time.Millisecond
	g := newGate(t, gateOptions{timeout: 200 * time.Millisecond, clock: clock, hold: hold, noConsumer: true})

	partial := dialFrom(t, g.addr, testPublicIP)
	if _, err := partial.Write(append([]byte{protocolLen}, protocolName[:10]...)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partial candidate handed off at the deadline", func() bool {
		return g.slots.handedOffCount() == 1
	})

	silent := dialFrom(t, g.addr, testPublicIP)
	requireClosedByPeer(t, silent, 2*time.Second, "silent socket at the deadline")
	if _, swarm := g.slots.counts(); swarm != 1 {
		t.Fatalf("after the silent socket closed, swarm pool holds %d, want only the partial candidate", swarm)
	}

	clock.Advance(hold)
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("partial candidate's hold expired but swarm pool holds %d", swarm)
	}
	requireClosedByPeer(t, partial, time.Second, "partial candidate after its hold")
}

// TestReplayCloseReleasesSlot checks the other release path. Accept returns the handed-off socket without
// releasing its slot, and closing that connection releases it.
func TestReplayCloseReleasesSlot(t *testing.T) {
	g := newGate(t, gateOptions{noConsumer: true})
	peer := dialFrom(t, g.addr, testPublicIP)
	if _, err := peer.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	conn := receiveWithin(t, 2*time.Second, "Accept", func() net.Conn {
		c, err := g.listener.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
			return nil
		}
		return c
	})
	if conn == nil {
		t.FailNow()
	}
	if _, swarm := g.slots.counts(); swarm != 1 {
		t.Fatalf("Accept released the slot: swarm pool holds %d, want 1", swarm)
	}
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err != nil || buf[0] != 0x00 {
		t.Fatalf("replayed byte = %x (err %v), want 00", buf, err)
	}
	conn.Close()
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("closing the handed-off connection left %d swarm slots held", swarm)
	}
}

// TestRegisteredMasterHandshakeReleasesSlotByCallback checks that a registered master's slot is released by the
// library's handshake callback, while the connection stays open.
func TestRegisteredMasterHandshakeReleasesSlotByCallback(t *testing.T) {
	g := newGate(t, gateOptions{})
	hash := g.registerTestHash(t)
	master := dialRawPeer(t, g.addr, testMasterIP, hash, false)
	master.awaitHandshakeWithin(time.Second)
	waitFor(t, "master slot released by the handshake callback", func() bool {
		masterUse, _ := g.slots.counts()
		return masterUse == 0
	})
	requireStillOpen(t, master.conn, 100*time.Millisecond, "master connection after its handshake")
}

// TestNonPlaintextFloodFromSpreadSourcesIsBounded is the regression for a flood of short non-plaintext
// connections. Each source sends one non-0x13 byte and then nothing, so anacrolix would wait for a handshake.
// The 140 sources are distinct loopback addresses. The swarm pool admits 16 of them, and the rest are closed at
// once. A registered master still connects, so the library's 128-pending limit is never reached.
func TestNonPlaintextFloodFromSpreadSourcesIsBounded(t *testing.T) {
	g := newGate(t, gateOptions{})
	hash := g.registerTestHash(t)
	const sources = 140
	conns := make([]net.Conn, 0, sources)
	for i := 0; i < sources; i++ {
		ip := net.IPv4(127, 0, 0, byte(2+i)).String()
		c := dialFrom(t, g.addr, ip)
		if _, err := c.Write([]byte{0x00}); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}

	var closed int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			if closedWithin(c, time.Second) {
				mu.Lock()
				closed++
				mu.Unlock()
			}
		}(c)
	}
	wg.Wait()
	const swarmCapacity = defaultSwarmHandshakeSlots
	if want := sources - swarmCapacity; closed != want {
		t.Fatalf("relay closed %d of %d flood sockets at accept, want %d", closed, sources, want)
	}
	if _, swarm := g.slots.counts(); swarm != swarmCapacity {
		t.Fatalf("swarm pool holds %d sockets, want %d", swarm, swarmCapacity)
	}

	master := dialRawPeer(t, g.addr, testMasterIP, hash, false)
	master.awaitHandshakeWithin(time.Second)
}

// TestPlaintextLookingPrefixIsHandedToClient checks a 0x13 start whose protocol name does not match. Such a
// candidate can be MSE, so it is handed to anacrolix with its bytes intact, and no torrent is created for it.
func TestPlaintextLookingPrefixIsHandedToClient(t *testing.T) {
	g := newGate(t, gateOptions{noConsumer: true})
	g.registerTestHash(t)
	candidate := make([]byte, handshakeLen)
	candidate[0] = protocolLen
	copy(candidate[1:], "not BitTorrent protocol")
	for i := 1 + len("not BitTorrent protocol"); i < len(candidate); i++ {
		candidate[i] = byte(i * 37)
	}

	peer := dialFrom(t, g.addr, testPublicIP)
	if _, err := peer.Write(candidate); err != nil {
		t.Fatal(err)
	}
	conn := receiveWithin(t, 2*time.Second, "Accept", func() net.Conn {
		c, err := g.listener.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
			return nil
		}
		return c
	})
	if conn == nil {
		t.FailNow()
	}
	got := make([]byte, handshakeLen)
	if _, err := conn.Read(got); err != nil || !bytes.Equal(got, candidate) {
		t.Fatalf("handed-off bytes differ from the candidate (err %v)", err)
	}
	if n := len(g.client.Torrents()); n != 1 {
		t.Fatalf("client holds %d torrents, want only the registered one", n)
	}
	conn.Close()
}

// TestMSEHandshakeForUnknownHashCreatesNoTorrent runs a scripted MSE initiator against a gate that has one
// registered hash. The initiator names a different hash, so anacrolix must fail the handshake and create nothing
// for it.
func TestMSEHandshakeForUnknownHashCreatesNoTorrent(t *testing.T) {
	g := newGate(t, gateOptions{timeout: time.Second, hold: 2 * time.Second})
	g.registerTestHash(t)
	unknown := testInfoHash(0x99)

	peer := dialFrom(t, g.addr, testPublicIP)
	if err := peer.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _, err := mse.InitiateHandshake(peer, unknown[:], nil, mse.AllSupportedCrypto)
	if err == nil {
		t.Fatal("MSE handshake for an unregistered hash succeeded")
	}
	if _, ok := g.client.Torrent(unknown); ok {
		t.Fatal("MSE handshake for an unregistered hash created a torrent")
	}
	if n := len(g.client.Torrents()); n != 1 {
		t.Fatalf("client holds %d torrents, want only the registered one", n)
	}
	waitFor(t, "MSE candidate's slot to be released", func() bool {
		_, swarm := g.slots.counts()
		return swarm == 0
	})
}

// scriptedListener wraps a real listener. Errors queued on inject are returned by the next Accept calls, ahead of
// real connections. A background pump accepts from the real listener, so an injected error wakes a blocked Accept
// and a real connection is never lost. Close stops the pump.
type scriptedListener struct {
	net.Listener
	inject  chan error
	results chan acceptResult
	closed  chan struct{}
	once    sync.Once
}

type acceptResult struct {
	conn net.Conn
	err  error
}

func newScriptedListener(inner net.Listener) *scriptedListener {
	l := &scriptedListener{
		Listener: inner,
		inject:   make(chan error, 8),
		results:  make(chan acceptResult),
		closed:   make(chan struct{}),
	}
	go func() {
		for {
			conn, err := inner.Accept()
			select {
			case l.results <- acceptResult{conn: conn, err: err}:
			case <-l.closed:
				if conn != nil {
					conn.Close()
				}
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return l
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	select {
	case err := <-l.inject:
		return nil, err
	default:
	}
	select {
	case err := <-l.inject:
		return nil, err
	case r := <-l.results:
		return r.conn, r.err
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *scriptedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// listenLoopback returns a loopback listener for scripted tests.
func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", testMasterIP+":0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// acceptOpError wraps errno the way the net package reports a failed accept.
func acceptOpError(errno syscall.Errno) error {
	return &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", errno)}
}

// TestRawFailureMakesAcceptTerminal checks that a permanent raw accept error ends an Accept that is already
// blocked, reports through Failed, and leaves Close able to complete.
func TestRawFailureMakesAcceptTerminal(t *testing.T) {
	raw := newScriptedListener(listenLoopback(t))
	g := newGate(t, gateOptions{raw: raw, noConsumer: true})

	acceptErr := make(chan error, 1)
	go func() {
		_, err := g.listener.Accept()
		acceptErr <- err
	}()
	injected := errors.New("injected permanent accept failure")
	raw.inject <- injected
	select {
	case err := <-acceptErr:
		if !errors.Is(err, injected) {
			t.Fatalf("Accept error = %v, want the injected error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Accept stayed blocked after a permanent raw failure")
	}
	select {
	case <-g.listener.Failed():
	case <-time.After(time.Second):
		t.Fatal("Failed was not closed after a permanent raw failure")
	}
	if !errors.Is(g.listener.FailErr(), injected) {
		t.Fatalf("FailErr = %v, want the injected error", g.listener.FailErr())
	}
	if err := g.listener.Close(); err != nil {
		t.Fatalf("Close after a permanent failure = %v", err)
	}
}

// TestPermanentFailureIsReportedOnceThenAcceptBlocksUntilClose checks the no-spin contract. The first blocked
// Accept returns the permanent error and Failed is closed. A later Accept blocks until Close, then returns
// net.ErrClosed, so a caller that keeps calling Accept cannot spin.
func TestPermanentFailureIsReportedOnceThenAcceptBlocksUntilClose(t *testing.T) {
	raw := newScriptedListener(listenLoopback(t))
	g := newGate(t, gateOptions{raw: raw, noConsumer: true})

	first := make(chan error, 1)
	go func() {
		_, err := g.listener.Accept()
		first <- err
	}()
	injected := errors.New("injected permanent accept failure")
	raw.inject <- injected
	select {
	case err := <-first:
		if !errors.Is(err, injected) {
			t.Fatalf("first Accept error = %v, want the injected error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first Accept stayed blocked after a permanent raw failure")
	}
	select {
	case <-g.listener.Failed():
	default:
		t.Fatal("Failed is not closed after the failure was reported")
	}

	second := make(chan error, 1)
	go func() {
		_, err := g.listener.Accept()
		second <- err
	}()
	select {
	case err := <-second:
		t.Fatalf("second Accept returned %v after the failure was reported; want it to block until Close", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := g.listener.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	select {
	case err := <-second:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("second Accept after Close = %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second Accept stayed blocked after Close")
	}
	if _, err := g.listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
	}
}

func TestCloseAfterFailureMakesAcceptClosed(t *testing.T) {
	raw := newScriptedListener(listenLoopback(t))
	raw.inject <- errors.New("injected permanent accept failure")
	g := newGate(t, gateOptions{raw: raw, noConsumer: true})
	select {
	case <-g.listener.Failed():
	case <-time.After(time.Second):
		t.Fatal("listener did not report its permanent failure")
	}
	if err := g.listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := g.listener.reportFailure(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("reportFailure after Close = %v, want net.ErrClosed", err)
	}
	if _, err := g.listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after failure and Close = %v, want net.ErrClosed", err)
	}
}

// TestAcceptErrorClassification checks which raw accept errors are retried. Resource pressure and aborted
// connections are transient. Everything else is permanent.
func TestAcceptErrorClassification(t *testing.T) {
	transient := []syscall.Errno{syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM, syscall.ECONNABORTED, syscall.EINTR}
	for _, errno := range transient {
		if !transientAcceptError(acceptOpError(errno)) {
			t.Errorf("%v is not classified transient", errno)
		}
	}
	permanent := []error{errors.New("boom"), net.ErrClosed, acceptOpError(syscall.EBADF), acceptOpError(syscall.EINVAL)}
	for _, err := range permanent {
		if transientAcceptError(err) {
			t.Errorf("%v is classified transient, want permanent", err)
		}
	}
}

// TestTransientAcceptErrorsAreRetried injects several consecutive transient errors before the first accept. For
// each transient errno, and for one mixed sequence, the listener must keep retrying, accept a real connection
// afterward, and not report a failure.
func TestTransientAcceptErrorsAreRetried(t *testing.T) {
	const consecutive = 3
	repeat := func(errno syscall.Errno) []syscall.Errno {
		out := make([]syscall.Errno, consecutive)
		for i := range out {
			out[i] = errno
		}
		return out
	}
	cases := []struct {
		name   string
		errnos []syscall.Errno
	}{
		{"too many open files", repeat(syscall.EMFILE)},
		{"too many open files in system", repeat(syscall.ENFILE)},
		{"no buffer space available", repeat(syscall.ENOBUFS)},
		{"cannot allocate memory", repeat(syscall.ENOMEM)},
		{"software caused connection abort", repeat(syscall.ECONNABORTED)},
		{"interrupted system call", repeat(syscall.EINTR)},
		{"mixed transient sequence", []syscall.Errno{syscall.EMFILE, syscall.ENOBUFS, syscall.ECONNABORTED, syscall.EINTR}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := newScriptedListener(listenLoopback(t))
			for _, errno := range tc.errnos {
				raw.inject <- acceptOpError(errno)
			}
			g := newGate(t, gateOptions{raw: raw, noConsumer: true})

			peer := dialFrom(t, g.addr, testPublicIP)
			if _, err := peer.Write([]byte{0x00}); err != nil {
				t.Fatal(err)
			}
			conn := receiveWithin(t, 2*time.Second, "Accept after transient errors", func() net.Conn {
				c, err := g.listener.Accept()
				if err != nil {
					t.Errorf("Accept: %v", err)
					return nil
				}
				return c
			})
			if conn == nil {
				t.FailNow()
			}
			conn.Close()
			select {
			case <-g.listener.Failed():
				t.Fatal("transient accept errors made the listener fail")
			default:
			}
		})
	}
}

// TestHoldRestartsWhenAccepted checks that the hold counts from Accept, not from the handoff. A socket that waits
// in the queue for half the hold and is then accepted keeps its slot for a full hold after Accept.
func TestHoldRestartsWhenAccepted(t *testing.T) {
	clock := newFakeClock()
	const hold = 300 * time.Millisecond
	g := newGate(t, gateOptions{clock: clock, hold: hold, noConsumer: true})

	peer := dialFrom(t, g.addr, testPublicIP)
	if _, err := peer.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "socket queued for Accept", func() bool { return g.slots.handedOffCount() == 1 })
	clock.Advance(hold / 2)
	if _, swarm := g.slots.counts(); swarm != 1 {
		t.Fatalf("queued socket released after half the hold: swarm pool holds %d", swarm)
	}

	conn := receiveWithin(t, time.Second, "Accept", func() net.Conn {
		c, err := g.listener.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
		}
		return c
	})
	if conn == nil {
		t.FailNow()
	}
	// Past the handoff deadline, but within a full hold of Accept: the socket still holds its slot.
	clock.Advance(hold - time.Millisecond)
	if _, swarm := g.slots.counts(); swarm != 1 {
		t.Fatalf("accepted socket released early: swarm pool holds %d, want 1", swarm)
	}
	clock.Advance(time.Millisecond)
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("hold after Accept expired but swarm pool holds %d", swarm)
	}
	requireClosedByPeer(t, peer, time.Second, "accepted socket after its hold")
	conn.Close()
}

// TestQueuedSocketExpiresBeforeAccept checks that a socket whose queue timer expires before Accept is never
// returned. The next live socket is returned instead.
func TestQueuedSocketExpiresBeforeAccept(t *testing.T) {
	clock := newFakeClock()
	const hold = 300 * time.Millisecond
	g := newGate(t, gateOptions{clock: clock, hold: hold, noConsumer: true})

	stale := dialFrom(t, g.addr, testPublicIP)
	if _, err := stale.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "stale socket queued", func() bool { return g.slots.handedOffCount() == 1 })
	clock.Advance(hold)
	requireClosedByPeer(t, stale, time.Second, "queued socket after its queue timer")
	if _, swarm := g.slots.counts(); swarm != 0 {
		t.Fatalf("expired queued socket left %d swarm slots held", swarm)
	}

	live := dialFrom(t, g.addr, "127.0.0.3")
	if _, err := live.Write([]byte{0x00}); err != nil {
		t.Fatal(err)
	}
	conn := receiveWithin(t, 2*time.Second, "Accept", func() net.Conn {
		c, err := g.listener.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
		}
		return c
	})
	if conn == nil {
		t.FailNow()
	}
	if got, want := conn.RemoteAddr().String(), live.LocalAddr().String(); got != want {
		t.Fatalf("Accept returned %s, want the live socket %s", got, want)
	}
	conn.Close()
}
