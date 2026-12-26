package main

import (
	"expvar"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pp "github.com/anacrolix/torrent/peer_protocol"
)

func scrapeMetrics(t *testing.T, addr string) string {
	t.Helper()
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{Proxy: nil},
	}
	resp, err := client.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("GET metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("metrics Content-Type = %q, want Prometheus text format", ct)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	return string(body)
}

func scrapeMetricsHandler(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func parseMetricLines(body string) map[string]float64 {
	out := make(map[string]float64)
	for _, line := range strings.Split(body, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		out[fields[0]] = value
	}
	return out
}

func metricSampleName(name string, labels map[string]string) string {
	if len(labels) == 0 {
		return name
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(labels[k]))
	}
	b.WriteByte('}')
	return b.String()
}

func requireMetric(t *testing.T, values map[string]float64, name string, labels map[string]string, want float64) {
	t.Helper()
	sample := metricSampleName(name, labels)
	got, ok := values[sample]
	if !ok {
		t.Fatalf("metric %s missing", sample)
	}
	if got != want {
		t.Fatalf("metric %s = %v, want %v", sample, got, want)
	}
}

func waitForMetricValue(t *testing.T, addr, name string, labels map[string]string, cond func(float64) bool) float64 {
	t.Helper()
	var got float64
	waitFor(t, "metric "+metricSampleName(name, labels), func() bool {
		values := parseMetricLines(scrapeMetrics(t, addr))
		v, ok := values[metricSampleName(name, labels)]
		if !ok {
			return false
		}
		got = v
		return cond(v)
	})
	return got
}

func TestMetricsEndpointExposesLibraryAndRelayMetrics(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxBufferBytes = 8 * pieceBlockSize
	a := startRateTestApp(t, cfg)
	_ = a
	waitForListener(t, cfg.MetricsListenAddr)

	body := scrapeMetrics(t, cfg.MetricsListenAddr)
	if !strings.Contains(body, "go_expvar{") || !strings.Contains(body, `key0="pieceHashedCorrect"`) {
		t.Fatalf("metrics output lacks anacrolix expvar metrics:\n%s", body)
	}
	values := parseMetricLines(body)
	requireMetric(t, values, "btr_buffer_capacity_bytes", nil, float64(cfg.MaxBufferBytes))
	requireMetric(t, values, "btr_buffer_used_bytes", nil, 0)
	requireMetric(t, values, "btr_buffer_reserved_bytes", nil, 0)
	requireMetric(t, values, "btr_buffer_pinned_bytes", nil, 0)
	requireMetric(t, values, "btr_buffer_free_bytes", nil, float64(cfg.MaxBufferBytes))
	requireMetric(t, values, "btr_buffer_pieces", nil, 0)
	requireMetric(t, values, "btr_buffer_open_torrents", nil, 0)
	requireMetric(t, values, "btr_master_piece_demand_pieces", nil, 0)
	requireMetric(t, values, "btr_active_leases", nil, 0)
	requireMetric(t, values, "btr_leases_expired_total", nil, 0)
	for _, class := range []string{"master", "swarm", "unknown"} {
		for _, direction := range []string{"received", "sent"} {
			requireMetric(t, values, "btr_peer_traffic_bytes_total",
				map[string]string{"class": class, "direction": direction}, 0)
		}
	}
	for _, class := range []string{"swarm", "unknown"} {
		requireMetric(t, values, "btr_public_upload_requests_total", map[string]string{"class": class}, 0)
	}

	// Relay metric labels are a fixed, bounded vocabulary.
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "btr_") {
			continue
		}
		open := strings.IndexByte(line, '{')
		if open < 0 {
			continue
		}
		closeBrace := strings.IndexByte(line[open:], '}')
		if closeBrace < 0 {
			t.Fatalf("malformed metric line %q", line)
		}
		for _, pair := range strings.Split(line[open+1:open+closeBrace], ",") {
			name := strings.SplitN(pair, "=", 2)[0]
			if name != "class" && name != "direction" {
				t.Fatalf("relay metric has unexpected label %q in %q", name, line)
			}
		}
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + cfg.MetricsListenAddr + "/")
	if err != nil {
		t.Fatalf("GET metrics root: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("metrics root status = %d, want 404", resp.StatusCode)
	}
}

func TestMetricsFilterPeerControlledMSEExpvar(t *testing.T) {
	mseMap, ok := expvar.Get("mseCryptoProvides").(*expvar.Map)
	if !ok {
		t.Fatalf("mseCryptoProvides expvar = %T, want *expvar.Map", expvar.Get("mseCryptoProvides"))
	}
	metrics, err := newRelayMetrics(nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("newRelayMetrics: %v", err)
	}
	handler := metrics.handler()

	countGoExpvarSamples := func(body string) int {
		n := 0
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "go_expvar") {
				n++
			}
		}
		return n
	}
	beforeBody := scrapeMetricsHandler(t, handler)
	beforeSamples := countGoExpvarSamples(beforeBody)
	if strings.Contains(beforeBody, "mseCryptoProvides") {
		t.Fatal("mseCryptoProvides expvar was exported")
	}
	for _, safe := range []string{`key0="pieceHashedCorrect"`} {
		if !strings.Contains(beforeBody, safe) {
			t.Fatalf("safe anacrolix expvar %s was not exported", safe)
		}
	}

	const distinctive = "btr-review-blocker-distinctive-mse-key-7f3a91"
	mseMap.Add(distinctive, 12345)
	t.Cleanup(func() { mseMap.Delete(distinctive) })

	afterBody := scrapeMetricsHandler(t, handler)
	if strings.Contains(afterBody, distinctive) {
		t.Fatalf("distinctive MSE expvar key %q was exported", distinctive)
	}
	if strings.Contains(afterBody, "mseCryptoProvides") {
		t.Fatal("mseCryptoProvides expvar generated a sample after inserting a peer-controlled key")
	}
	if afterSamples := countGoExpvarSamples(afterBody); afterSamples != beforeSamples {
		t.Fatalf("go_expvar sample count changed from %d to %d after inserting an MSE expvar key", beforeSamples, afterSamples)
	}
}

func TestMetricsFilterPeerControlledTorrentExpvarKeys(t *testing.T) {
	torrentMap, ok := expvar.Get("torrent").(*expvar.Map)
	if !ok {
		t.Fatalf("torrent expvar = %T, want *expvar.Map", expvar.Get("torrent"))
	}
	metrics, err := newRelayMetrics(nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("newRelayMetrics: %v", err)
	}
	handler := metrics.handler()

	// Add safe static torrent keys so the nested map has deterministic exported samples.
	safeKeys := []string{"messages written of type Piece", "holepunch error messages received"}
	for _, key := range safeKeys {
		torrentMap.Add(key, 7)
	}
	t.Cleanup(func() {
		for _, key := range safeKeys {
			torrentMap.Delete(key)
		}
	})
	beforeBody := scrapeMetricsHandler(t, handler)
	if !strings.Contains(beforeBody, `key0="torrent"`) {
		t.Fatal("torrent expvar was not exported")
	}
	for _, key := range safeKeys {
		if !strings.Contains(beforeBody, key) {
			t.Fatalf("safe torrent expvar %q was not exported", key)
		}
	}
	countGoExpvarSamples := func(body string) int {
		n := 0
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "go_expvar") {
				n++
			}
		}
		return n
	}
	beforeSamples := countGoExpvarSamples(beforeBody)

	const distinctive = "btr-review-distinctive-protocol-name-92ce"
	protocolKey := fmt.Sprintf("Extended messages written for protocol %q", distinctive)
	holepunchKey := "holepunch unknown 250 ipv4 messages received"
	torrentMap.Add(protocolKey, 1)
	torrentMap.Add(holepunchKey, 1)
	t.Cleanup(func() {
		torrentMap.Delete(protocolKey)
		torrentMap.Delete(holepunchKey)
	})

	afterBody := scrapeMetricsHandler(t, handler)
	if strings.Contains(afterBody, distinctive) {
		t.Fatalf("distinctive dynamic protocol expvar key %q was exported", distinctive)
	}
	if strings.Contains(afterBody, "Extended messages written for protocol") {
		t.Fatal("dynamic extended-protocol torrent expvar key was exported")
	}
	if !strings.Contains(afterBody, holepunchKey) {
		t.Fatal("bounded holepunch torrent expvar key was not exported")
	}
	if !strings.Contains(afterBody, `key0="torrent"`) {
		t.Fatal("torrent expvar disappeared after filtering dynamic keys")
	}
	for _, key := range safeKeys {
		if !strings.Contains(afterBody, key) {
			t.Fatalf("safe torrent expvar %q disappeared after filtering dynamic keys", key)
		}
	}
	if afterSamples := countGoExpvarSamples(afterBody); afterSamples != beforeSamples+1 {
		t.Fatalf("go_expvar sample count changed from %d to %d; want exactly the bounded holepunch sample added", beforeSamples, afterSamples)
	}
}

func TestMetricsConcurrentScrapes(t *testing.T) {
	cfg := testConfig(t)
	a := startRateTestApp(t, cfg)
	waitForListener(t, cfg.MetricsListenAddr)

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Get("http://" + cfg.MetricsListenAddr + "/metrics")
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("status %d", resp.StatusCode)
				return
			}
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent metrics scrape: %v", err)
	}
	_ = a
}

func TestMetricsListenerDefaultBindingAndSeparation(t *testing.T) {
	cfg := testConfig(t)
	a := startRateTestApp(t, cfg)
	waitForListener(t, cfg.MetricsListenAddr)
	waitForListener(t, cfg.ControlAPIListenAddr)
	tcpAddr, ok := a.metricsListener.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsLoopback() {
		t.Fatalf("default metrics listener address = %v, want loopback TCP address", a.metricsListener.Addr())
	}

	// The control API listener does not serve /metrics.
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + cfg.ControlAPIListenAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET control API /metrics: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("control API /metrics status = %d, want 404", resp.StatusCode)
	}

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close: %v", errs)
	}
	requireNotListening(t, cfg.MetricsListenAddr)
}

func TestMetricsListenerWildcardBinding(t *testing.T) {
	_, port, err := net.SplitHostPort(freeLoopbackAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.MetricsListenAddr = net.JoinHostPort("0.0.0.0", port)
	a := startRateTestApp(t, cfg)
	loopbackAddr := net.JoinHostPort("127.0.0.1", port)
	waitForListener(t, loopbackAddr)

	tcpAddr, ok := a.metricsListener.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsUnspecified() {
		t.Fatalf("metrics listener address = %v, want wildcard TCP address", a.metricsListener.Addr())
	}
	if body := scrapeMetrics(t, loopbackAddr); !strings.Contains(body, "btr_buffer_capacity_bytes") {
		t.Fatalf("wildcard metrics response lacks buffer metrics: %q", body)
	}

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close: %v", errs)
	}
	requireNotListening(t, loopbackAddr)
}

func TestMetricsListenerSpecificInterfaceBinding(t *testing.T) {
	ip := firstNonLoopbackIPv4()
	if ip == nil {
		t.Skip("no non-loopback IPv4 interface address")
	}
	_, port, err := net.SplitHostPort(freeLoopbackAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	addr := net.JoinHostPort(ip.String(), port)
	cfg := testConfig(t)
	cfg.MetricsListenAddr = addr
	a := startRateTestApp(t, cfg)
	waitForListener(t, addr)

	tcpAddr, ok := a.metricsListener.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.Equal(ip) {
		t.Fatalf("metrics listener address = %v, want interface address %s", a.metricsListener.Addr(), ip)
	}
	if body := scrapeMetrics(t, addr); !strings.Contains(body, "btr_buffer_capacity_bytes") {
		t.Fatalf("interface-bound metrics response lacks buffer metrics: %q", body)
	}

	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close: %v", errs)
	}
	requireNotListening(t, addr)
}

func firstNonLoopbackIPv4() net.IP {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipNet.IP.To4()
		if ip != nil && !ip.IsLoopback() && !ip.IsUnspecified() {
			return ip
		}
	}
	return nil
}

func TestMetricsListenerIPv6Loopback(t *testing.T) {
	probe, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback listener unavailable: %v", err)
	}
	metricsAddr := probe.Addr().String()
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.MetricsListenAddr = metricsAddr
	cfg.MaxBufferBytes = 4 * pieceBlockSize
	a := startRateTestApp(t, cfg)
	waitForListener(t, metricsAddr)
	tcpAddr, ok := a.metricsListener.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsLoopback() || tcpAddr.IP.To4() != nil {
		t.Fatalf("metrics listener address = %v, want IPv6 loopback", a.metricsListener.Addr())
	}
	values := parseMetricLines(scrapeMetrics(t, metricsAddr))
	requireMetric(t, values, "btr_buffer_capacity_bytes", nil, float64(cfg.MaxBufferBytes))
	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close: %v", errs)
	}
	requireNotListening(t, metricsAddr)
}

func TestMetricsLeaseExpiryAndBufferCleanupBaseline(t *testing.T) {
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), 4, 2, clock)
	metrics, err := newRelayMetrics(f.buffer, nil, f.registry, nil)
	if err != nil {
		t.Fatalf("newRelayMetrics: %v", err)
	}
	handler := metrics.handler()

	s := f.register(t, testInfoHash(0xd1), nil)
	p := testPiece(s.storage, 0, testBlock)
	if _, err := p.WriteAt(pattern(int(testBlock), 3), 0); err != nil {
		t.Fatalf("write buffered piece: %v", err)
	}
	if err := p.MarkComplete(); err != nil {
		t.Fatalf("mark buffered piece complete: %v", err)
	}
	reader, err := p.NewReader()
	if err != nil {
		t.Fatalf("pin buffered piece: %v", err)
	}
	t.Cleanup(func() { _ = reader.Close() })

	values := parseMetricLines(scrapeMetricsHandler(t, handler))
	requireMetric(t, values, "btr_active_leases", nil, 1)
	requireMetric(t, values, "btr_leases_expired_total", nil, 0)
	requireMetric(t, values, "btr_buffer_used_bytes", nil, float64(testBlock))
	requireMetric(t, values, "btr_buffer_pinned_bytes", nil, float64(testBlock))
	requireMetric(t, values, "btr_buffer_pieces", nil, 1)
	requireMetric(t, values, "btr_buffer_open_torrents", nil, 1)
	requireMetric(t, values, "btr_buffer_free_bytes", nil, 3*float64(testBlock))

	// Expiry closes the session's handle, but the pinned piece stays charged until its reader closes.
	clock.Advance(testLeaseDuration)
	values = parseMetricLines(scrapeMetricsHandler(t, handler))
	requireMetric(t, values, "btr_active_leases", nil, 0)
	requireMetric(t, values, "btr_leases_expired_total", nil, 1)
	requireMetric(t, values, "btr_buffer_used_bytes", nil, float64(testBlock))
	requireMetric(t, values, "btr_buffer_pinned_bytes", nil, float64(testBlock))
	requireMetric(t, values, "btr_buffer_pieces", nil, 1)
	requireMetric(t, values, "btr_buffer_open_torrents", nil, 0)
	requireMetric(t, values, "btr_buffer_free_bytes", nil, 3*float64(testBlock))

	if err := reader.Close(); err != nil {
		t.Fatalf("close pinned piece reader: %v", err)
	}
	values = parseMetricLines(scrapeMetricsHandler(t, handler))
	requireMetric(t, values, "btr_active_leases", nil, 0)
	requireMetric(t, values, "btr_leases_expired_total", nil, 1)
	requireMetric(t, values, "btr_buffer_used_bytes", nil, 0)
	requireMetric(t, values, "btr_buffer_pinned_bytes", nil, 0)
	requireMetric(t, values, "btr_buffer_pieces", nil, 0)
	requireMetric(t, values, "btr_buffer_open_torrents", nil, 0)
	requireMetric(t, values, "btr_buffer_free_bytes", nil, 4*float64(testBlock))

	// A later scrape does not count the same expiry again.
	values = parseMetricLines(scrapeMetricsHandler(t, handler))
	requireMetric(t, values, "btr_leases_expired_total", nil, 1)
}

func TestMetricsRelayUpdatesAndCleanupBaseline(t *testing.T) {
	tt := newMemTorrent(t, 2)
	cfg := testConfig(t)
	cfg.MasterAllowlist = testMasters(t)
	cfg.MaxBufferBytes = int64(4 * testPieceLength)
	a := startRateTestApp(t, cfg)
	waitForListener(t, cfg.MetricsListenAddr)
	metricsAddr := cfg.MetricsListenAddr

	s, _, err := a.registry.Register(tt.hash, nil, testLeaseDuration)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.torrent.SetInfoBytes(tt.infoBytes); err != nil {
		t.Fatalf("SetInfoBytes: %v", err)
	}
	<-s.torrent.GotInfo()

	waitForMetricValue(t, metricsAddr, "btr_active_leases", nil, func(v float64) bool { return v == 1 })
	writePiece(t, s.storage.Impl(), tt, 0)
	waitForMetricValue(t, metricsAddr, "btr_buffer_used_bytes", nil, func(v float64) bool {
		return v == float64(testPieceLength)
	})

	relay := relayTCPAddr(t, cfg.BitTorrentListenAddr)
	swarm := dialRawPeer(t, relay, testPublicIP, tt.hash, true)
	swarm.awaitHandshake()
	swarm.awaitMessage("HaveNone for the fast swarm peer", ofType(pp.HaveNone))
	swarm.send(pp.Message{Type: pp.Interested})
	swarm.send(pp.Message{Type: pp.Request, Index: 0, Begin: 0, Length: testChunk})
	swarm.awaitMessage("reject for a public upload request", ofType(pp.Reject))
	publicRequests := waitForMetricValue(t, metricsAddr, "btr_public_upload_requests_total",
		map[string]string{"class": "swarm"}, func(v float64) bool { return v >= 1 })
	if publicRequests < 1 {
		t.Fatalf("public swarm upload request attempts = %v, want at least 1", publicRequests)
	}

	master := dialRawPeer(t, relay, testMasterIP, tt.hash, true)
	master.awaitHandshake()
	waitFor(t, "both peer connections in the session", func() bool {
		return len(s.torrent.PeerConns()) == 2
	})

	// A connected master with no claims demands every piece.
	waitForMetricValue(t, metricsAddr, "btr_master_piece_demand_pieces", nil, func(v float64) bool {
		return v == float64(tt.numPieces())
	})
	// Both classes exchange peer-wire traffic in both directions.
	for _, class := range []string{"master", "swarm"} {
		for _, direction := range []string{"received", "sent"} {
			waitForMetricValue(t, metricsAddr, "btr_peer_traffic_bytes_total",
				map[string]string{"class": class, "direction": direction}, func(v float64) bool { return v > 0 })
		}
	}

	beforeDrop := parseMetricLines(scrapeMetrics(t, metricsAddr))
	masterRecv := beforeDrop[metricSampleName("btr_peer_traffic_bytes_total",
		map[string]string{"class": "master", "direction": "received"})]
	swarmSent := beforeDrop[metricSampleName("btr_peer_traffic_bytes_total",
		map[string]string{"class": "swarm", "direction": "sent"})]

	// Send more bytes after the last scrape. The master reports no pieces and then all pieces; with
	// one connected master, all pieces is completion and drops the whole session, closing connections
	// so only the asynchronous close sample can account for those bytes.
	haveNone := haveNoneMsg()
	haveAll := haveAllMsg()
	extraMasterBytes := len(haveNone.MustMarshalBinary()) + len(haveAll.MustMarshalBinary())
	master.send(haveNone)
	master.send(haveAll)
	waitFor(t, "master completion to drop the session", func() bool {
		_, ok := a.registry.Lookup(tt.hash)
		return !ok
	})
	if a.registry.Drop(tt.hash) {
		t.Fatal("Drop reported a session after completion drop")
	}
	waitFor(t, "traffic sampler to process closed connections", func() bool {
		a.traffic.mu.Lock()
		defer a.traffic.mu.Unlock()
		return len(a.traffic.conns) == 0 && len(a.traffic.pendingClose) == 0
	})
	waitForMetricValue(t, metricsAddr, "btr_active_leases", nil, func(v float64) bool { return v == 0 })
	waitForMetricValue(t, metricsAddr, "btr_buffer_used_bytes", nil, func(v float64) bool { return v == 0 })
	waitForMetricValue(t, metricsAddr, "btr_master_piece_demand_pieces", nil, func(v float64) bool { return v == 0 })
	waitForMetricValue(t, metricsAddr, "btr_buffer_free_bytes", nil, func(v float64) bool {
		return v == float64(cfg.MaxBufferBytes)
	})

	// Traffic counters remain cumulative after session cleanup, and the final close sample includes
	// bytes received after the last scrape.
	afterDrop := parseMetricLines(scrapeMetrics(t, metricsAddr))
	if got := afterDrop[metricSampleName("btr_peer_traffic_bytes_total",
		map[string]string{"class": "master", "direction": "received"})]; got < masterRecv+float64(extraMasterBytes) {
		t.Fatalf("master received traffic after cleanup = %v, want at least %v (pre-close %v + %d post-scrape bytes)",
			got, masterRecv+float64(extraMasterBytes), masterRecv, extraMasterBytes)
	}
	if got := afterDrop[metricSampleName("btr_peer_traffic_bytes_total",
		map[string]string{"class": "swarm", "direction": "sent"})]; got < swarmSent {
		t.Fatalf("swarm sent traffic after cleanup = %v, want at least %v", got, swarmSent)
	}
	requireMetric(t, afterDrop, "btr_leases_expired_total", nil, 0)
}
