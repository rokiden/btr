package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
	"github.com/anacrolix/torrent/storage"
)

const (
	// testPieceLength is four 16 KiB chunks. Four pieces (256 KiB) exceed the fork's 100 KiB
	// upload-ratio limit, so a master download of the whole torrent checks that uploads are not capped.
	testPieceLength = 64 << 10
	testChunk       = 16 << 10
	// testMasterIP is the only address in the test master allowlist. testPublicIP is outside it, so
	// its connections are swarm (or unknown, when no swarm rule exists). Both are loopback addresses,
	// so the tests need no public network.
	testMasterIP = "127.0.0.1"
	testPublicIP = "127.0.0.2"
)

// testMasters returns the master allowlist for these tests: 127.0.0.1 only.
func testMasters(t *testing.T) []*net.IPNet {
	t.Helper()
	networks, err := parseCIDRs(testMasterIP + "/32")
	if err != nil {
		t.Fatal(err)
	}
	return networks
}

// memTorrent is a torrent whose piece data and metainfo are built in memory, with correct SHA-1
// piece hashes, so a downloading client verifies every piece.
type memTorrent struct {
	data      []byte
	info      metainfo.Info
	infoBytes []byte
	hash      metainfo.Hash
}

func newMemTorrent(t *testing.T, pieces int) *memTorrent {
	t.Helper()
	data := make([]byte, pieces*testPieceLength)
	for i := range data {
		data[i] = byte(i*31 + i>>8)
	}
	hashes := make([]byte, 0, pieces*sha1.Size)
	for i := 0; i < pieces; i++ {
		sum := sha1.Sum(data[i*testPieceLength : (i+1)*testPieceLength])
		hashes = append(hashes, sum[:]...)
	}
	info := metainfo.Info{
		Name:        "peer-class-test",
		PieceLength: testPieceLength,
		Length:      int64(len(data)),
		Pieces:      hashes,
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	return &memTorrent{data: data, info: info, infoBytes: infoBytes, hash: metainfo.Hash(sha1.Sum(infoBytes))}
}

func (m *memTorrent) numPieces() int {
	return len(m.data) / testPieceLength
}

func (m *memTorrent) piece(i int) []byte {
	return m.data[i*testPieceLength : (i+1)*testPieceLength]
}

// writePiece stores piece i of m in impl and marks it complete. The geometry comes from m.info, so
// the piece can be stored before the torrent has metadata.
func writePiece(t *testing.T, impl storage.TorrentImpl, m *memTorrent, i int) {
	t.Helper()
	p := impl.Piece(m.info.Piece(i))
	if _, err := p.WriteAt(m.piece(i), 0); err != nil {
		t.Fatalf("write piece %d: %v", i, err)
	}
	if err := p.MarkComplete(); err != nil {
		t.Fatalf("complete piece %d: %v", i, err)
	}
}

// relayFixture is the production client configuration behind the production knownHashListener, on
// loopback. The session holds the first have pieces in the in-memory buffer. It never downloads.
type relayFixture struct {
	t        *testing.T
	torrent  *memTorrent
	registry *torrentRegistry
	client   *torrent.Client
	session  *torrentSession
	addr     *net.TCPAddr
}

// newRelayFixture registers tt, stores its first have pieces as complete, and starts the listener.
// configure, if not nil, may change the client configuration before the client is created.
func newRelayFixture(t *testing.T, tt *memTorrent, have int, configure func(*torrent.ClientConfig)) *relayFixture {
	t.Helper()
	g := newGate(t, gateOptions{blocks: len(tt.data) / testChunk, configure: configure})
	s, _, err := g.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	for i := 0; i < have; i++ {
		writePiece(t, s.storage.Impl(), tt, i)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()
	return &relayFixture{
		t:        t,
		torrent:  tt,
		registry: g.registry,
		client:   g.client,
		session:  s,
		addr:     g.addr,
	}
}

// complete stores piece i and announces it, as a finished download would.
func (f *relayFixture) complete(i int) {
	f.t.Helper()
	writePiece(f.t, f.session.storage.Impl(), f.torrent, i)
	f.session.torrent.Piece(i).UpdateCompletion()
}

// classesByHost returns the class the relay assigned to each connected remote host.
func (f *relayFixture) classesByHost() map[string]torrent.PeerClass {
	f.t.Helper()
	out := make(map[string]torrent.PeerClass)
	for _, pc := range f.session.torrent.PeerConns() {
		host, _, err := net.SplitHostPort(pc.RemoteAddr.String())
		if err != nil {
			f.t.Fatalf("remote address %q: %v", pc.RemoteAddr, err)
		}
		out[host] = pc.PeerClass()
	}
	return out
}

// newMasterClient returns a downloader on loopback that connects to the relay from 127.0.0.1, which
// is a master in these tests. It holds the metadata, so it requests pieces as soon as they are offered.
// The returned recorder holds every availability message the client receives from the relay.
func newMasterClient(t *testing.T, tt *memTorrent, relay *net.TCPAddr) (*torrent.Torrent, *availabilityRecorder) {
	t.Helper()
	seen := &availabilityRecorder{}
	cl := newLoopbackPeerClientWith(t, func(cfg *torrent.ClientConfig) {
		cfg.Callbacks.ReadMessage = seen.observe
	})
	mt, _ := cl.AddTorrentInfoHash(tt.hash)
	if err := mt.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("master SetInfoBytes: %v", err)
	}
	// Pieces are wanted only once they have a priority; without it the master never dials.
	mt.DownloadAll()
	mt.AddPeers([]torrent.PeerInfo{{Addr: relay, Trusted: true}})
	return mt, seen
}

// availabilityRecord is one availability message a client received.
type availabilityRecord struct {
	typ   pp.MessageType
	index int    // Have
	bits  []bool // Bitfield, copied
}

// availabilityRecorder keeps the availability messages a client receives, in order. Its callback runs on
// connection goroutines, so the log is guarded by a mutex. Tests read the log instead of connection state,
// which can change after a connection closes.
type availabilityRecorder struct {
	mu      sync.Mutex
	records []availabilityRecord
}

func (r *availabilityRecorder) observe(_ *torrent.PeerConn, msg *pp.Message) {
	if msg.Keepalive {
		return
	}
	switch msg.Type {
	case pp.Bitfield, pp.Have, pp.HaveAll, pp.HaveNone:
	default:
		return
	}
	rec := availabilityRecord{typ: msg.Type, index: int(msg.Index)}
	if msg.Type == pp.Bitfield {
		rec.bits = append([]bool(nil), msg.Bitfield...)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec)
}

// snapshot returns the records received so far, in order.
func (r *availabilityRecorder) snapshot() []availabilityRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]availabilityRecord(nil), r.records...)
}

// haveIndexes returns the piece indexes of the Have messages in recs, in order.
func haveIndexes(recs []availabilityRecord) []int {
	var out []int
	for _, rec := range recs {
		if rec.typ == pp.Have {
			out = append(out, rec.index)
		}
	}
	return out
}

// requireInitialBitfield fails unless the first availability message is a Bitfield announcing exactly the
// pieces in have, among n pieces.
func requireInitialBitfield(t *testing.T, recs []availabilityRecord, n int, have []int) {
	t.Helper()
	if len(recs) == 0 || recs[0].typ != pp.Bitfield {
		t.Fatalf("first availability message = %+v, want a Bitfield", recs)
	}
	bits := recs[0].bits
	if len(bits) < n {
		t.Fatalf("initial bitfield has %d bits, want at least %d", len(bits), n)
	}
	want := make([]bool, n)
	for _, i := range have {
		want[i] = true
	}
	for i := 0; i < n; i++ {
		if bits[i] != want[i] {
			t.Fatalf("initial bitfield bit %d = %t, want %t (bits %v)", i, bits[i], want[i], bits[:n])
		}
	}
}

// rawPeer is a scripted BitTorrent peer. It speaks the wire protocol directly, so the test chooses
// every message it sends, including requests a choking peer should not make.
type rawPeer struct {
	t         *testing.T
	conn      net.Conn
	handshake chan struct{} // closed once the relay answers for the requested hash
	done      chan struct{} // closed when the connection's reader stops
	mu        sync.Mutex
	msgs      []pp.Message
}

// dialRawPeer connects from localIP to the relay and sends a plaintext handshake for infoHash. fast
// sets the Fast Extension bit. It does not wait for the relay's answer.
func dialRawPeer(t *testing.T, relay *net.TCPAddr, localIP string, infoHash metainfo.Hash, fast bool) *rawPeer {
	t.Helper()
	return dialRawPeerWithID(t, relay, localIP, infoHash, fast, "-BTRTEST-00000000001")
}

// dialRawPeerWithID is dialRawPeer with an explicit peer ID, for tests with more than one raw peer.
func dialRawPeerWithID(t *testing.T, relay *net.TCPAddr, localIP string, infoHash metainfo.Hash, fast bool, peerID string) *rawPeer {
	t.Helper()
	dialer := net.Dialer{Timeout: 2 * time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(localIP)}}
	conn, err := dialer.Dial("tcp", relay.String())
	if err != nil {
		t.Fatalf("dial from %s: %v", localIP, err)
	}
	t.Cleanup(func() { conn.Close() })

	var reserved pp.PeerExtensionBits
	reserved.SetBit(pp.ExtensionBitFast, fast)
	hs := make([]byte, handshakeLen)
	hs[0] = protocolLen
	copy(hs[1:1+protocolLen], protocolName)
	copy(hs[20:28], reserved[:])
	copy(hs[infoHashStart:infoHashEnd], infoHash[:])
	copy(hs[peerIDStart:peerIDEnd], peerID)
	if _, err := conn.Write(hs); err != nil {
		t.Fatalf("send handshake: %v", err)
	}

	p := &rawPeer{t: t, conn: conn, handshake: make(chan struct{}), done: make(chan struct{})}
	go p.read(infoHash)
	return p
}

// read consumes the relay's handshake, then records every peer-wire message until the connection ends.
func (p *rawPeer) read(infoHash metainfo.Hash) {
	defer close(p.done)
	hs := make([]byte, handshakeLen)
	if _, err := io.ReadFull(p.conn, hs); err != nil {
		return
	}
	if hs[0] != protocolLen || string(hs[1:1+protocolLen]) != protocolName ||
		!bytes.Equal(hs[infoHashStart:infoHashEnd], infoHash[:]) {
		return
	}
	close(p.handshake)

	dec := pp.Decoder{R: bufio.NewReader(p.conn), MaxLength: 1 << 18}
	for {
		var msg pp.Message
		if err := dec.Decode(&msg); err != nil {
			return
		}
		if msg.Keepalive {
			continue
		}
		p.mu.Lock()
		p.msgs = append(p.msgs, msg)
		p.mu.Unlock()
	}
}

// closeFromRelay makes the relay close p's connection, then waits for p's reader to finish. An oversized length
// prefix is a protocol error, so the relay closes the connection. The reader records each message before it reads
// the next, so once done is closed, every message the relay sent has been recorded. This is a barrier, not a
// timed window.
func (p *rawPeer) closeFromRelay() {
	p.t.Helper()
	if _, err := p.conn.Write([]byte{0xff, 0xff, 0xff, 0xff}); err != nil {
		p.t.Fatalf("send oversized frame: %v", err)
	}
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
		p.t.Fatal("relay did not close the connection after a protocol error")
	}
}

func (p *rawPeer) send(msg pp.Message) {
	p.t.Helper()
	if _, err := p.conn.Write(msg.MustMarshalBinary()); err != nil {
		p.t.Fatalf("send %v: %v", msg.Type, err)
	}
}

// received returns a copy of the messages read so far.
func (p *rawPeer) received() []pp.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]pp.Message(nil), p.msgs...)
}

func (p *rawPeer) awaitHandshake() {
	p.t.Helper()
	p.awaitHandshakeWithin(5 * time.Second)
}

// awaitHandshakeWithin fails unless the relay answers the handshake within d.
func (p *rawPeer) awaitHandshakeWithin(d time.Duration) {
	p.t.Helper()
	select {
	case <-p.handshake:
	case <-p.done:
		p.t.Fatal("relay closed the connection instead of answering the handshake")
	case <-time.After(d):
		p.t.Fatalf("relay did not answer the handshake within %s", d)
	}
}

// awaitClosed fails unless the relay closes the connection without answering the handshake.
func (p *rawPeer) awaitClosed() {
	p.t.Helper()
	select {
	case <-p.handshake:
		p.t.Fatal("relay answered a handshake it should have refused")
	case <-p.done:
	case <-time.After(5 * time.Second):
		p.t.Fatal("timed out waiting for the relay to close the connection")
	}
}

// awaitMessage waits until a received message satisfies match.
func (p *rawPeer) awaitMessage(what string, match func(pp.Message) bool) {
	p.t.Helper()
	waitFor(p.t, what, func() bool {
		for _, m := range p.received() {
			if match(m) {
				return true
			}
		}
		return false
	})
}

// requireNoneOf fails if p received a message of any listed type.
func requireNoneOf(t *testing.T, p *rawPeer, types ...pp.MessageType) {
	t.Helper()
	for _, m := range p.received() {
		for _, typ := range types {
			if m.Type == typ {
				t.Fatalf("peer received %v; want none of %v", m.Type, types)
			}
		}
	}
}

// swarmDenied lists the messages a swarm or unknown peer must never receive: any availability,
// allowed-fast set, unchoke, or piece data.
var swarmDenied = []pp.MessageType{pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece}

func ofType(typ pp.MessageType) func(pp.Message) bool {
	return func(m pp.Message) bool { return m.Type == typ }
}

// TestPeerClassFollowsRemoteAddress checks that the handshake assigns master to a master address
// and swarm to any other address, and that the class appears in the diagnostics.
func TestPeerClassFollowsRemoteAddress(t *testing.T) {
	tt := newMemTorrent(t, 2)
	f := newRelayFixture(t, tt, 2, nil)

	master := dialRawPeer(t, f.addr, testMasterIP, tt.hash, false)
	public := dialRawPeer(t, f.addr, testPublicIP, tt.hash, false)
	master.awaitHandshake()
	public.awaitHandshake()
	waitFor(t, "both peers in the session", func() bool { return len(f.session.torrent.PeerConns()) == 2 })

	classes := f.classesByHost()
	if got := classes[testMasterIP]; got != peerClassMaster {
		t.Fatalf("master address class = %q, want %q", got, peerClassMaster)
	}
	if got := classes[testPublicIP]; got != peerClassSwarm {
		t.Fatalf("public address class = %q, want %q", got, peerClassSwarm)
	}
	for _, pc := range f.session.torrent.PeerConns() {
		if want := "class=" + string(pc.PeerClass()); !strings.Contains(peerDescription(pc), want) {
			t.Fatalf("diagnostics %q lack %q", peerDescription(pc), want)
		}
	}
}

// TestPublicPeerMayConnectOnlyForRegisteredHash checks the pre-registration gate for a peer outside
// the master allowlist: an unregistered hash is refused and creates nothing, and a registered hash is
// answered.
func TestPublicPeerMayConnectOnlyForRegisteredHash(t *testing.T) {
	tt := newMemTorrent(t, 1)
	f := newRelayFixture(t, tt, 1, nil)

	unknown := testInfoHash(0x55)
	refused := dialRawPeer(t, f.addr, testPublicIP, unknown, false)
	refused.awaitClosed()
	if _, ok := f.client.Torrent(unknown); ok {
		t.Fatal("handshake for an unregistered hash created a client torrent")
	}
	if n := f.registry.Len(); n != 1 {
		t.Fatalf("registry has %d sessions after an unregistered handshake, want 1", n)
	}

	accepted := dialRawPeer(t, f.addr, testPublicIP, tt.hash, false)
	accepted.awaitHandshake()
}

// TestMasterGetsAvailabilityAndUploads checks that a master receives the initial bitfield, a later HAVE,
// and every piece, although the relay sends more than the fork's 100 KiB upload-ratio limit.
func TestMasterGetsAvailabilityAndUploads(t *testing.T) {
	tt := newMemTorrent(t, 4)
	f := newRelayFixture(t, tt, 3, nil)
	master, seen := newMasterClient(t, tt, f.addr)

	waitFor(t, "master's initial bitfield", func() bool { return len(seen.snapshot()) > 0 })
	requireInitialBitfield(t, seen.snapshot(), tt.numPieces(), []int{0, 1, 2})

	f.complete(3)
	waitFor(t, "master's HAVE for piece 3", func() bool { return len(haveIndexes(seen.snapshot())) == 1 })
	if got := haveIndexes(seen.snapshot()); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("master received Have indexes %v, want [3]", got)
	}
	waitFor(t, "master to download every piece", func() bool {
		return master.BytesCompleted() == int64(len(tt.data))
	})
}

// TestSwarmPeerLearnsNoAvailability checks that a swarm peer receives neither the initial bitfield nor a
// later HAVE, while a master connected at the same time receives both.
func TestSwarmPeerLearnsNoAvailability(t *testing.T) {
	tt := newMemTorrent(t, 4)
	f := newRelayFixture(t, tt, 3, nil)

	fast := dialRawPeer(t, f.addr, testPublicIP, tt.hash, true)
	plain := dialRawPeer(t, f.addr, testPublicIP, tt.hash, false)
	fast.awaitHandshake()
	plain.awaitHandshake()
	// With Fast negotiated, the relay's only initial announcement for a swarm peer is HaveNone, so it
	// marks the end of the initial messages.
	fast.awaitMessage("HaveNone for the fast swarm peer", ofType(pp.HaveNone))

	master, seen := newMasterClient(t, tt, f.addr)
	waitFor(t, "master's initial bitfield", func() bool { return len(seen.snapshot()) > 0 })
	requireInitialBitfield(t, seen.snapshot(), tt.numPieces(), []int{0, 1, 2})

	f.complete(3)
	waitFor(t, "master's HAVE for piece 3", func() bool { return len(haveIndexes(seen.snapshot())) == 1 })
	if got := haveIndexes(seen.snapshot()); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("master received Have indexes %v, want [3]", got)
	}
	waitFor(t, "master to download every piece", func() bool {
		return master.BytesCompleted() == int64(len(tt.data))
	})

	// The master's HAVE shows the relay has announced piece 3 to its connections. Each swarm connection is
	// closed by the relay, which makes the check exact: nothing the relay sent is still unrecorded.
	fast.closeFromRelay()
	plain.closeFromRelay()
	requireNoneOf(t, fast, swarmDenied...)
	requireNoneOf(t, plain, swarmDenied...)
}

// TestSwarmRequestGetsNoPiecePayload checks that requests from a choked swarm peer receive a reject, or
// are ignored, and never piece data. The relay holds every piece, so each request would be served if
// the class allowed it.
func TestSwarmRequestGetsNoPiecePayload(t *testing.T) {
	tt := newMemTorrent(t, 2)
	f := newRelayFixture(t, tt, 2, nil)

	requests := []pp.Message{
		{Type: pp.Request, Index: 0, Begin: 0, Length: testChunk},
		{Type: pp.Request, Index: 0, Begin: testChunk, Length: testChunk},
		{Type: pp.Request, Index: 1, Begin: 0, Length: testChunk},
	}

	fast := dialRawPeer(t, f.addr, testPublicIP, tt.hash, true)
	fast.awaitHandshake()
	fast.awaitMessage("HaveNone for the fast swarm peer", ofType(pp.HaveNone))
	fast.send(pp.Message{Type: pp.Interested})
	for _, r := range requests {
		fast.send(r)
	}
	// Each refused request gets a reject. The reject for each request shows the relay processed it. The relay
	// then closes the connection, so every message it sent has been recorded before the check.
	for _, r := range requests {
		fast.awaitMessage("reject for a choked request", func(m pp.Message) bool {
			return m.Type == pp.Reject && m.Index == r.Index && m.Begin == r.Begin
		})
	}
	fast.closeFromRelay()
	requireNoneOf(t, fast, swarmDenied...)
}

// TestUnknownClassGetsNothing checks the PeerClassUnknown policy. With no swarm rule, a public peer is
// unknown, and the unknown policy denies availability, allowed-fast, unchoke, and piece data.
func TestUnknownClassGetsNothing(t *testing.T) {
	tt := newMemTorrent(t, 2)
	f := newRelayFixture(t, tt, 2, func(cfg *torrent.ClientConfig) {
		// Only the master rule. Every other connection is PeerClassUnknown.
		cfg.PeerClassRules = peerClassRules(testMasters(t))[:1]
	})

	peer := dialRawPeer(t, f.addr, testPublicIP, tt.hash, true)
	peer.awaitHandshake()
	peer.awaitMessage("HaveNone for the unknown-class peer", ofType(pp.HaveNone))
	peer.send(pp.Message{Type: pp.Interested})
	peer.send(pp.Message{Type: pp.Request, Index: 0, Begin: 0, Length: testChunk})
	peer.awaitMessage("reject for a choked request", ofType(pp.Reject))
	// The class is read while the connection is live. The relay closes it next, so every message it sent is then
	// recorded.
	if got := f.classesByHost()[testPublicIP]; got != torrent.PeerClassUnknown {
		t.Fatalf("public address class = %q, want %q", got, torrent.PeerClassUnknown)
	}
	peer.closeFromRelay()
	requireNoneOf(t, peer, swarmDenied...)
}

// stringAddr is a PeerRemoteAddr for remoteInNetworks tests.
type stringAddr string

func (s stringAddr) String() string { return string(s) }

func TestRemoteInNetworks(t *testing.T) {
	masters := testMasters(t)
	cases := []struct {
		addr string
		want bool
	}{
		{"127.0.0.1:6881", true},
		{"[::ffff:127.0.0.1]:6881", true},
		{"127.0.0.2:6881", false},
		{"203.0.113.9:6881", false},
		{"[2001:db8::1]:6881", false},
		{"not-an-address", false},
		{"127.0.0.1", false},
	}
	for _, tc := range cases {
		if got := remoteInNetworks(stringAddr(tc.addr), masters); got != tc.want {
			t.Errorf("remoteInNetworks(%q) = %t, want %t", tc.addr, got, tc.want)
		}
	}
	if remoteInNetworks(nil, masters) {
		t.Error("nil address matched a master network")
	}
	if remoteInNetworks(stringAddr("127.0.0.1:1"), nil) {
		t.Error("address matched an empty master allowlist")
	}
}

// TestPeerClassPoliciesGrantOnlyMasters checks the policy table, and that the client accepts it.
func TestPeerClassPoliciesGrantOnlyMasters(t *testing.T) {
	want := map[torrent.PeerClass]torrent.PeerClassPolicy{
		peerClassMaster:          {AdvertiseAvailability: true, AllowUploads: true},
		peerClassSwarm:           {AdvertiseAvailability: false, AllowUploads: false},
		torrent.PeerClassUnknown: {AdvertiseAvailability: false, AllowUploads: false},
	}
	if got := peerClassPolicies(); !reflect.DeepEqual(got, want) {
		t.Fatalf("policies = %+v, want %+v", got, want)
	}
	cl, err := torrent.NewClient(newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false))
	if err != nil {
		t.Fatalf("NewClient with production class config: %v", err)
	}
	if errs := cl.Close(); len(errs) != 0 {
		t.Fatalf("close: %v", errs)
	}
}

// messageCounter counts the messages a client receives, by type and in total. Its callback runs on
// connection goroutines, so the counts are guarded by a mutex. The callback touches nothing else.
type messageCounter struct {
	mu     sync.Mutex
	counts map[pp.MessageType]int
	total  int
}

func newMessageCounter() *messageCounter {
	return &messageCounter{counts: make(map[pp.MessageType]int)}
}

func (c *messageCounter) observe(_ *torrent.PeerConn, msg *pp.Message) {
	if msg.Keepalive {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts[msg.Type]++
	c.total++
}

func (c *messageCounter) count(typ pp.MessageType) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[typ]
}

func (c *messageCounter) totalCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

// wireTap wraps a client's connection and parses the relay's frames inside Read, before the library sees
// the bytes. At EOF it therefore knows every frame the relay sent. readDone closes only when Read returns
// an error, EOF included. Messages decoded before that EOF are still dispatched to callbacks afterwards,
// so readDone alone does not prove that every callback has run.
type wireTap struct {
	net.Conn
	readDone chan struct{}
	once     sync.Once

	mu            sync.Mutex
	buf           []byte
	handshakeRead bool // the relay's handshake has been consumed
	badHandshake  bool
	frames        int // non-keepalive frames
}

func newWireTap(conn net.Conn) *wireTap {
	return &wireTap{Conn: conn, readDone: make(chan struct{})}
}

func (w *wireTap) Read(p []byte) (int, error) {
	n, err := w.Conn.Read(p)
	w.mu.Lock()
	w.absorb(p[:n])
	w.mu.Unlock()
	if err != nil {
		w.once.Do(func() { close(w.readDone) })
	}
	return n, err
}

// absorb parses the bytes from one Read. The caller holds mu.
func (w *wireTap) absorb(b []byte) {
	w.buf = append(w.buf, b...)
	if !w.handshakeRead {
		if len(w.buf) < handshakeLen {
			return
		}
		if w.buf[0] != protocolLen || string(w.buf[1:1+protocolLen]) != protocolName {
			w.badHandshake = true
		}
		w.buf = w.buf[handshakeLen:]
		w.handshakeRead = true
	}
	for len(w.buf) >= 4 {
		n := int(binary.BigEndian.Uint32(w.buf[:4]))
		if len(w.buf) < 4+n {
			return
		}
		if n > 0 {
			w.frames++
		}
		w.buf = w.buf[4+n:]
	}
}

// snapshot returns the frames parsed so far and whether the handshake was not plaintext BitTorrent.
func (w *wireTap) snapshot() (frames int, badHandshake bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.frames, w.badHandshake
}

// tapDialer dials from localIP and wraps every connection in a wireTap. It is the swarm source's only
// dialer, so its connections are the relay's connections as the source sees them.
type tapDialer struct {
	localIP string
	mu      sync.Mutex
	taps    []*wireTap
}

func (d *tapDialer) DialerNetwork() string { return "tcp" }

func (d *tapDialer) Dial(ctx context.Context, addr string) (net.Conn, error) {
	nd := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(d.localIP)}}
	conn, err := nd.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	tap := newWireTap(conn)
	d.mu.Lock()
	d.taps = append(d.taps, tap)
	d.mu.Unlock()
	return tap, nil
}

// lastTap returns the most recent connection the dialer made.
func (d *tapDialer) lastTap() (*wireTap, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.taps) == 0 {
		return nil, false
	}
	return d.taps[len(d.taps)-1], true
}

// newSwarmSource returns a local client that holds tt completely in memory. It dials from localIP, which
// is outside the master allowlist, so the relay classifies its connection as swarm. It has no listener.
// Header obfuscation is off, so the relay's frames are plaintext for the wire tap. The counter sees every
// message the client receives, and the dialer keeps its connection's wire tap.
func newSwarmSource(t *testing.T, tt *memTorrent, localIP string) (*torrent.Torrent, *messageCounter, *tapDialer) {
	t.Helper()
	buffer := newTestPieceBuffer(t, len(tt.data)/testChunk)
	t.Cleanup(func() { buffer.Close() })
	handle, err := buffer.openTorrent()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < tt.numPieces(); i++ {
		writePiece(t, handle.Impl(), tt, i)
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.DialForPeerConns = false
	cfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{}
	// The source must not be capped by the fork's upload-ratio limit while it serves the relay.
	cfg.Seed = true
	received := newMessageCounter()
	cfg.Callbacks.ReadMessage = received.observe
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	dialer := &tapDialer{localIP: localIP}
	cl.AddDialer(dialer)

	st, _ := cl.AddTorrentOpt(torrent.AddTorrentOpts{
		InfoHash: tt.hash,
		Storage:  sessionStorage{handle: handle},
	})
	if err := st.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("source SetInfoBytes: %v", err)
	}
	<-st.GotInfo()
	return st, received, dialer
}

// requireAbsent fails if received any message of the listed types. stage names the check in the message.
func requireAbsent(t *testing.T, received *messageCounter, stage string, types ...pp.MessageType) {
	t.Helper()
	for _, typ := range types {
		if n := received.count(typ); n != 0 {
			t.Fatalf("%s: swarm source received %d %v messages, want 0", stage, n, typ)
		}
	}
}

// TestSwarmSourceFeedsRelayDownloadWhenAllowed checks the download path that Step 11 will use. The relay
// starts with piece 0, so its initial announcement is a bitfield-type message when its policy allows
// availability. The swarm source must receive no Bitfield, HaveAll, or Have, before or after the download.
// With data download disabled, the relay gets nothing more. After AllowDataDownload, it downloads the rest
// from that source. The class policy does not restrict downloads.
func TestSwarmSourceFeedsRelayDownloadWhenAllowed(t *testing.T) {
	tt := newMemTorrent(t, 4)
	f := newRelayFixture(t, tt, 1, nil)
	source, received, dialer := newSwarmSource(t, tt, testPublicIP)
	source.AddPeers([]torrent.PeerInfo{{Addr: f.addr, Trusted: true}})

	waitFor(t, "relay to hold the swarm source connection", func() bool {
		return len(f.session.torrent.PeerConns()) == 1
	})
	waitFor(t, "source to hold its connection to the relay", func() bool {
		return len(source.PeerConns()) == 1
	})
	// Positive control: the relay's initial announcement reaches the source. Any availability message counts,
	// so this does not depend on which message the policy sends.
	waitFor(t, "relay's initial availability message to reach the source", func() bool {
		return received.count(pp.HaveNone)+received.count(pp.Bitfield)+
			received.count(pp.HaveAll)+received.count(pp.Have) > 0
	})
	requireAbsent(t, received, "initial", pp.Bitfield, pp.HaveAll, pp.Have)

	// Keep the relay's connection object so its class can be checked after the connection ends.
	relayConn := f.session.torrent.PeerConns()[0]
	if got := f.classesByHost()[testPublicIP]; got != peerClassSwarm {
		t.Fatalf("source class = %q, want %q", got, peerClassSwarm)
	}

	// Negative control: data download is disabled, so the relay keeps only the piece it already had.
	// The window is a bound, not a barrier. A download that was merely slow would still fail the check below.
	baseline := int64(testPieceLength)
	if got := f.session.torrent.BytesCompleted(); got != baseline {
		t.Fatalf("relay has %d bytes before download, want the pre-seeded %d", got, baseline)
	}
	time.Sleep(200 * time.Millisecond)
	if got := f.session.torrent.BytesCompleted(); got != baseline {
		t.Fatalf("relay downloaded %d bytes with data download disabled, want %d", got, baseline)
	}

	f.session.torrent.AllowDataDownload()
	// Allowing data download does not make pieces wanted. DownloadAll gives them priority, as a session
	// that wants the whole torrent does; in production, Step 11's scheduler decides this.
	f.session.torrent.DownloadAll()
	waitFor(t, "relay to download every piece from the swarm source", func() bool {
		return f.session.torrent.BytesCompleted() == int64(len(tt.data))
	})
	if got := relayConn.PeerClass(); got != peerClassSwarm {
		t.Fatalf("downloading connection class = %q, want %q", got, peerClassSwarm)
	}
	for i := 0; i < tt.numPieces(); i++ {
		p := f.session.storage.Impl().Piece(tt.info.Piece(i))
		got := make([]byte, testPieceLength)
		if _, err := p.ReadAt(got, 0); err != nil {
			t.Fatalf("read downloaded piece %d: %v", i, err)
		}
		if !bytes.Equal(got, tt.piece(i)) {
			t.Fatalf("downloaded piece %d differs from the source data", i)
		}
	}

	// Barrier. Drop the relay session so the relay closes the source connection. Do not close the
	// source's connection here: a closed connection stops callback dispatch for messages already read.
	tap, ok := dialer.lastTap()
	if !ok {
		t.Fatal("source did not dial through the wire tap")
	}
	if !f.registry.Drop(tt.hash) {
		t.Fatal("Drop reported no session")
	}
	select {
	case <-tap.readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("source connection did not reach EOF after the download")
	}
	frames, badHandshake := tap.snapshot()
	if badHandshake {
		t.Fatal("relay's handshake was not plaintext BitTorrent; the wire tap cannot parse it")
	}
	// Every frame the relay sent has been parsed by the tap. Wait until each has reached the callback.
	waitFor(t, "source callbacks to cover every relay frame", func() bool {
		return received.totalCount() == frames
	})
	requireAbsent(t, received, "after download", pp.Bitfield, pp.HaveAll, pp.Have)
}
