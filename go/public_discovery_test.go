package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

const testTrackerIntervalSeconds = 3600

// localTracker is a deterministic HTTP tracker for loopback tests. It records announces and
// answers with a fixed compact IPv4 peer list per info hash.
type localTracker struct {
	srv *httptest.Server

	mu         sync.Mutex
	events     map[string][]trackerRecord
	peersByKey map[string][]*net.TCPAddr
}

type trackerRecord struct {
	event string
	port  int
}

func parseIntQuery(v string) int {
	n := 0
	for _, c := range v {
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + int(c-'0')
	}
	return n
}

func newLocalTracker(t *testing.T) *localTracker {
	t.Helper()
	tr := &localTracker{
		events:     make(map[string][]trackerRecord),
		peersByKey: make(map[string][]*net.TCPAddr),
	}
	tr.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		key := fmt.Sprintf("%x", []byte(q.Get("info_hash")))
		tr.mu.Lock()
		tr.events[key] = append(tr.events[key], trackerRecord{
			event: q.Get("event"),
			port:  parseIntQuery(q.Get("port")),
		})
		peers := append([]*net.TCPAddr(nil), tr.peersByKey[key]...)
		tr.mu.Unlock()

		var compact bytes.Buffer
		for _, peer := range peers {
			ip4 := peer.IP.To4()
			if ip4 == nil || peer.Port < 1 || peer.Port > 65535 {
				continue
			}
			compact.Write(ip4)
			var port [2]byte
			binary.BigEndian.PutUint16(port[:], uint16(peer.Port))
			compact.Write(port[:])
		}
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "d8:intervali%de5:peers%d:%se", testTrackerIntervalSeconds, compact.Len(), compact.Bytes())
	}))
	t.Cleanup(tr.srv.Close)
	return tr
}

func (tr *localTracker) announceURL() string { return tr.srv.URL + "/announce" }

func (tr *localTracker) addPeer(h metainfo.Hash, addr *net.TCPAddr) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	key := fmt.Sprintf("%x", h[:])
	tr.peersByKey[key] = append(tr.peersByKey[key], addr)
}

func (tr *localTracker) records(h metainfo.Hash) []trackerRecord {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]trackerRecord(nil), tr.events[fmt.Sprintf("%x", h[:])]...)
}

func (tr *localTracker) countEvent(h metainfo.Hash, event string) int {
	n := 0
	for _, rec := range tr.records(h) {
		if rec.event == event {
			n++
		}
	}
	return n
}

// newDiscoverableSource returns a local loopback source with complete metadata and pieces. It
// listens on TCP at listenIP so the relay can discover and dial it as a public (swarm) peer.
func newDiscoverableSource(t *testing.T, tt *memTorrent, listenIP string) (*torrent.Client, *torrent.Torrent, *messageCounter, *net.TCPAddr) {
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
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.Seed = true
	cfg.ListenHost = func(string) string { return listenIP }
	cfg.ListenPort = 0
	received := newMessageCounter()
	cfg.Callbacks.ReadMessage = received.observe
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })

	st, _ := cl.AddTorrentOpt(torrent.AddTorrentOpts{
		InfoHash: tt.hash,
		Storage:  sessionStorage{handle: handle},
	})
	if err := st.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("source SetInfoBytes: %v", err)
	}
	<-st.GotInfo()
	addr := &net.TCPAddr{IP: net.ParseIP(listenIP), Port: cl.LocalPort()}
	return cl, st, received, addr
}

// newUTPSource returns a local loopback source that only accepts and dials uTP. It has complete
// metadata and pieces and listens on listenIP so the relay can classify it as public.
func newUTPSource(t *testing.T, tt *memTorrent, listenIP string) (*torrent.Torrent, *messageCounter, int) {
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
	cfg.DisableUTP = false
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.Seed = true
	cfg.ListenHost = func(string) string { return listenIP }
	cfg.ListenPort = 0
	received := newMessageCounter()
	cfg.Callbacks.ReadMessage = received.observe
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	st, _ := cl.AddTorrentOpt(torrent.AddTorrentOpts{
		InfoHash: tt.hash,
		Storage:  sessionStorage{handle: handle},
	})
	if err := st.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("source SetInfoBytes: %v", err)
	}
	<-st.GotInfo()
	return st, received, cl.LocalPort()
}

// putTorrent sends a control API PUT to addr from loopback.
func putTorrent(t *testing.T, addr string, h metainfo.Hash, body string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, "http://"+addr+torrentsPathPrefix+hashHex(h), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", jsonContentType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", req.URL, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestProductionClientConfigEnablesPublicDiscovery(t *testing.T) {
	cfg := newClientConfig(t.TempDir(), testMasters(t), false, false)
	if cfg.DisableTrackers || cfg.NoDHT || cfg.DisablePEX {
		t.Fatalf("public discovery disabled: trackers=%t dht=%t pex=%t",
			cfg.DisableTrackers, cfg.NoDHT, cfg.DisablePEX)
	}
	if cfg.DisableUTP {
		t.Fatal("uTP is disabled")
	}
	if !cfg.DialForPeerConns {
		t.Fatal("built-in dialing is disabled")
	}
	// TCP listening must stay behind knownHashListener; outgoing TCP is added as explicit dialers.
	if !cfg.DisableTCP {
		t.Fatal("library TCP listener is enabled; incoming TCP must use knownHashListener")
	}

	// configureClientListen binds uTP/DHT UDP on the configured BitTorrent address and port.
	addr := freeLoopbackAddr(t)
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	if err := configureClientListen(cfg, addr); err != nil {
		t.Fatalf("configureClientListen: %v", err)
	}
	cl, err := newRelayClient(cfg)
	if err != nil {
		t.Fatalf("newRelayClient: %v", err)
	}
	defer cl.Close()
	wantAddr := addr
	found := false
	for _, la := range cl.ListenAddrs() {
		if la.String() == wantAddr {
			found = true
		}
	}
	if !found {
		t.Fatalf("client listeners = %v, want UDP listener at %s", cl.ListenAddrs(), wantAddr)
	}
}

func TestPublicTrackerDiscoveryAndMetadataExchange(t *testing.T) {
	tt := newMemTorrent(t, 2)
	tracker := newLocalTracker(t)
	_, source, received, sourceAddr := newDiscoverableSource(t, tt, testPublicIP)
	tracker.addPeer(tt.hash, sourceAddr)

	cfg := testConfig(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a, err := startApp(cfg, t.TempDir())
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	defer func() {
		if errs := a.Close(); len(errs) != 0 {
			t.Errorf("Close: %v", errs)
		}
	}()
	waitForListener(t, cfg.ControlAPIListenAddr)

	body := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":300}`, tracker.announceURL())
	if status := putTorrent(t, cfg.ControlAPIListenAddr, tt.hash, body); status != http.StatusCreated {
		t.Fatalf("control API PUT status = %d, want 201", status)
	}
	s, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("registered session missing")
	}

	waitFor(t, "tracker started announce", func() bool { return tracker.countEvent(tt.hash, "started") == 1 })
	waitFor(t, "metadata from discovered public peer", func() bool { return s.torrent.Info() != nil })
	if got := s.torrent.Metainfo().InfoBytes; !bytes.Equal(got, tt.infoBytes) {
		t.Fatalf("obtained metadata differs from source metadata")
	}
	waitFor(t, "relay connection to discovered source", func() bool { return len(s.torrent.PeerConns()) == 1 })
	waitFor(t, "source connection from relay", func() bool { return len(source.PeerConns()) == 1 })
	if class := s.torrent.PeerConns()[0].PeerClass(); class != peerClassSwarm {
		t.Fatalf("discovered public peer class = %q, want %q", class, peerClassSwarm)
	}

	// Metadata exchange is allowed, but piece data download remains disabled until Step 11 and the
	// public source remains source-only: no availability, upload permission, or piece requests.
	baseline := s.torrent.BytesCompleted()
	if baseline != 0 {
		t.Fatalf("relay completed %d piece bytes before scheduler exists", baseline)
	}
	time.Sleep(200 * time.Millisecond)
	if got := s.torrent.BytesCompleted(); got != 0 {
		t.Fatalf("relay downloaded %d piece bytes with piece downloads disabled", got)
	}
	if stats := a.buffer.Stats(); stats.Pieces != 0 || stats.UsedBytes != 0 {
		t.Fatalf("piece buffer admitted data without scheduler: %+v", stats)
	}
	requireAbsent(t, received, "metadata exchange", pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece)
	if n := received.count(pp.Request); n != 0 {
		t.Fatalf("public source received %d piece requests, want 0", n)
	}
	_, configuredPortText, err := net.SplitHostPort(cfg.BitTorrentListenAddr)
	if err != nil {
		t.Fatal(err)
	}
	configuredPort := parseIntQuery(configuredPortText)
	if recs := tracker.records(tt.hash); len(recs) == 0 || recs[0].event != "started" || recs[0].port != configuredPort {
		t.Fatalf("tracker announces = %+v, want started reading peers on configured port %d", recs, configuredPort)
	}

	// Dropping the session stops tracker announces and tears down the public source connection.
	if !a.registry.Drop(tt.hash) {
		t.Fatal("Drop reported no session")
	}
	waitFor(t, "tracker stopped announce after drop", func() bool { return tracker.countEvent(tt.hash, "stopped") == 1 })
	waitFor(t, "source connection closed after drop", func() bool { return len(source.PeerConns()) == 0 })
}

func TestPublicUTPConnectionExchangesMetadata(t *testing.T) {
	tt := newMemTorrent(t, 2)
	cfg := testConfig(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a, err := startApp(cfg, t.TempDir())
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	defer func() {
		if errs := a.Close(); len(errs) != 0 {
			t.Errorf("Close: %v", errs)
		}
	}()

	if _, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration); err != nil {
		t.Fatalf("Register: %v", err)
	}
	s, ok := a.registry.Lookup(tt.hash)
	if !ok {
		t.Fatal("registered session missing")
	}

	source, received, _ := newUTPSource(t, tt, testPublicIP)
	_, relayPortText, err := net.SplitHostPort(cfg.BitTorrentListenAddr)
	if err != nil {
		t.Fatal(err)
	}
	relayAddr := &net.UDPAddr{IP: net.ParseIP(loopbackHost), Port: parseIntQuery(relayPortText)}
	source.AddPeers([]torrent.PeerInfo{{Addr: relayAddr, Trusted: true}})

	waitFor(t, "metadata over uTP from public source", func() bool { return s.torrent.Info() != nil })
	if got := s.torrent.Metainfo().InfoBytes; !bytes.Equal(got, tt.infoBytes) {
		t.Fatal("obtained metadata differs from uTP source metadata")
	}
	waitFor(t, "relay connection to uTP source", func() bool { return len(s.torrent.PeerConns()) == 1 })
	waitFor(t, "source connection to relay over uTP", func() bool { return len(source.PeerConns()) == 1 })
	pc := s.torrent.PeerConns()[0]
	if pc.Network != "udp" && pc.Network != "udp4" && pc.Network != "udp6" {
		t.Fatalf("relay connection network = %q, want uTP UDP network", pc.Network)
	}
	if class := pc.PeerClass(); class != peerClassSwarm {
		t.Fatalf("uTP public source class = %q, want %q", class, peerClassSwarm)
	}

	time.Sleep(150 * time.Millisecond)
	if got := s.torrent.BytesCompleted(); got != 0 {
		t.Fatalf("relay downloaded %d piece bytes over uTP with downloads disabled", got)
	}
	requireAbsent(t, received, "uTP metadata exchange", pp.Bitfield, pp.HaveAll, pp.Have, pp.AllowedFast, pp.Unchoke, pp.Piece)
	if n := received.count(pp.Request); n != 0 {
		t.Fatalf("uTP public source received %d piece requests, want 0", n)
	}
}

func TestTrackerReplacementAndDropLifecycle(t *testing.T) {
	trackerA := newLocalTracker(t)
	trackerB := newLocalTracker(t)
	cfg := newClientConfig(t.TempDir(), testMasters(t), false, false)
	cfg.NoDHT = true
	cfg.DisableUTP = true
	cfg.DisablePEX = true
	cfg.ListenPacket = nil
	f := newRegistryFixtureWith(t, cfg, 4, 2, newFakeClock())
	h := testInfoHash(0xd1)

	s, _, err := f.registry.Register(h, [][]string{{trackerA.announceURL()}}, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register A: %v", err)
	}
	waitFor(t, "tracker A started", func() bool { return trackerA.countEvent(h, "started") == 1 })

	updated, reg, err := f.registry.Register(h, [][]string{{trackerB.announceURL()}}, testLeaseDuration)
	if err != nil || reg.created {
		t.Fatalf("update to B = created %t, err %v", reg.created, err)
	}
	if updated != s {
		t.Fatal("tracker replacement replaced the active session")
	}
	waitFor(t, "tracker A stopped on replacement", func() bool { return trackerA.countEvent(h, "stopped") == 1 })
	waitFor(t, "tracker B started after replacement", func() bool { return trackerB.countEvent(h, "started") == 1 })
	if recs := trackerA.records(h); len(recs) != 2 || recs[0].event != "started" || recs[1].event != "stopped" {
		t.Fatalf("tracker A events = %+v, want started then stopped", recs)
	}

	// Repeating the same tracker list is idempotent: the kept tracker is not stopped or restarted.
	if _, reg, err := f.registry.Register(h, [][]string{{trackerB.announceURL()}}, testLeaseDuration); err != nil || reg.created {
		t.Fatalf("repeat B = created %t, err %v", reg.created, err)
	}
	time.Sleep(150 * time.Millisecond)
	if got := trackerB.countEvent(h, "started"); got != 1 {
		t.Fatalf("tracker B started announces = %d after idempotent update, want 1", got)
	}
	if got := trackerB.countEvent(h, "stopped"); got != 0 {
		t.Fatalf("tracker B stopped announces = %d after idempotent update, want 0", got)
	}

	if !f.registry.Drop(h) {
		t.Fatal("Drop reported no session")
	}
	waitFor(t, "tracker B stopped on drop", func() bool { return trackerB.countEvent(h, "stopped") == 1 })
	if recs := trackerB.records(h); len(recs) != 2 || recs[0].event != "started" || recs[1].event != "stopped" {
		t.Fatalf("tracker B events = %+v, want started then stopped", recs)
	}
	if f.registry.Contains(h) {
		t.Fatal("dropped session still registered")
	}
}
