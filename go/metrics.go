package main

import (
	"encoding/json"
	"expvar"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Peer traffic metrics use a fixed label vocabulary. The only classes are the three known
// classes; no peer address or info hash is ever used as a label.
const (
	trafficClassMaster = iota
	trafficClassSwarm
	trafficClassUnknown
	trafficClassCount
)

var trafficClassLabels = [trafficClassCount]string{"master", "swarm", "unknown"}

func trafficClassIndex(class torrent.PeerClass) int {
	switch class {
	case peerClassMaster:
		return trafficClassMaster
	case peerClassSwarm:
		return trafficClassSwarm
	default:
		return trafficClassUnknown
	}
}

// peerTrafficTracker maintains cumulative peer-wire byte counters per bounded peer class, plus a
// count of piece-upload Request messages observed from public peer classes. Library PeerConnStats
// are sampled while connections are live (when the endpoint is scraped) and once more
// asynchronously after PeerConnClosed, because callbacks may run while the library holds its locks
// and must not call PeerConn.Stats.
type peerTrafficTracker struct {
	mu           sync.Mutex
	conns        map[*torrent.PeerConn]*trafficConnState
	pendingClose []*torrent.PeerConn
	closed       bool
	received     [trafficClassCount]uint64
	sent         [trafficClassCount]uint64

	publicUploadRequests [trafficClassCount]atomic.Uint64

	wake      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	// sampleMu serializes Stats calls and state updates so the live scrape and the close sampler
	// never double-count a connection's bytes.
	sampleMu sync.Mutex
}

type trafficConnState struct {
	class     int
	received  int64
	sent      int64
	closeSeen bool
}

func newPeerTrafficTracker() *peerTrafficTracker {
	t := &peerTrafficTracker{
		conns: make(map[*torrent.PeerConn]*trafficConnState),
		wake:  make(chan struct{}, 1),
		done:  make(chan struct{}),
	}
	t.wg.Add(1)
	go t.run()
	return t
}

func (t *peerTrafficTracker) run() {
	defer t.wg.Done()
	for {
		select {
		case <-t.wake:
			t.processClosed()
		case <-t.done:
			return
		}
	}
}

// install adds the traffic and public-upload-request callbacks to cfg, preserving callbacks
// already set.
func (t *peerTrafficTracker) install(cfg *torrent.ClientConfig) {
	cfg.Callbacks.PeerConnAdded = append(cfg.Callbacks.PeerConnAdded, t.onPeerConnAdded)
	previousClosed := cfg.Callbacks.PeerConnClosed
	cfg.Callbacks.PeerConnClosed = func(pc *torrent.PeerConn) {
		if previousClosed != nil {
			previousClosed(pc)
		}
		t.onPeerConnClosed(pc)
	}
	previous := cfg.Callbacks.ReadMessage
	cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
		if previous != nil {
			previous(pc, msg)
		}
		t.onReadMessage(pc, msg)
	}
}

func (t *peerTrafficTracker) onPeerConnAdded(pc *torrent.PeerConn) {
	if pc == nil {
		return
	}
	state := &trafficConnState{class: trafficClassIndex(pc.PeerClass())}
	t.mu.Lock()
	if !t.closed {
		if _, ok := t.conns[pc]; !ok {
			t.conns[pc] = state
		}
	}
	t.mu.Unlock()
}

func (t *peerTrafficTracker) onPeerConnClosed(pc *torrent.PeerConn) {
	if pc == nil {
		return
	}
	t.mu.Lock()
	if !t.closed {
		if state, ok := t.conns[pc]; ok && !state.closeSeen {
			state.closeSeen = true
			t.pendingClose = append(t.pendingClose, pc)
			select {
			case t.wake <- struct{}{}:
			default:
			}
		}
	}
	t.mu.Unlock()
}

// onReadMessage counts piece-upload Request messages observed from public peer classes. The
// callback runs before the library validates or handles the request, so this counts request
// attempts, not confirmed policy-generated Rejects. Production policy denies uploads to these
// classes regardless of validation outcome.
func (t *peerTrafficTracker) onReadMessage(pc *torrent.PeerConn, msg *pp.Message) {
	if pc == nil || msg == nil || msg.Keepalive || msg.Type != pp.Request {
		return
	}
	switch pc.PeerClass() {
	case peerClassMaster:
		return
	case peerClassSwarm:
		t.publicUploadRequests[trafficClassSwarm].Add(1)
	default:
		t.publicUploadRequests[trafficClassUnknown].Add(1)
	}
}

func (t *peerTrafficTracker) applyStatsLocked(state *trafficConnState, stats torrent.PeerStats) {
	received := stats.BytesRead.Int64()
	if received > state.received {
		t.received[state.class] += uint64(received - state.received)
		state.received = received
	}
	sent := stats.BytesWritten.Int64()
	if sent > state.sent {
		t.sent[state.class] += uint64(sent - state.sent)
		state.sent = sent
	}
}

// sampleAll records any new bytes on active connections. The caller must hold sampleMu.
func (t *peerTrafficTracker) sampleAll() {
	t.sampleMu.Lock()
	defer t.sampleMu.Unlock()

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	type entry struct {
		pc    *torrent.PeerConn
		state *trafficConnState
	}
	entries := make([]entry, 0, len(t.conns))
	for pc, state := range t.conns {
		entries = append(entries, entry{pc: pc, state: state})
	}
	t.mu.Unlock()

	for _, e := range entries {
		t.applySample(e.pc, e.state, false)
	}
}

// applySample reads one connection's library stats and applies the delta. remove deletes the
// connection from tracking; it is set only for connections whose close callback has run. The caller
// must hold sampleMu.
func (t *peerTrafficTracker) applySample(pc *torrent.PeerConn, state *trafficConnState, remove bool) {
	if pc == nil || state == nil {
		return
	}
	stats := pc.Stats()
	t.mu.Lock()
	defer t.mu.Unlock()
	cur, ok := t.conns[pc]
	if !ok || cur != state {
		return
	}
	t.applyStatsLocked(cur, stats)
	if remove {
		delete(t.conns, pc)
	}
}

func (t *peerTrafficTracker) processClosed() {
	t.sampleMu.Lock()
	defer t.sampleMu.Unlock()

	for {
		t.mu.Lock()
		if len(t.pendingClose) == 0 {
			t.mu.Unlock()
			return
		}
		pc := t.pendingClose[0]
		t.pendingClose = t.pendingClose[1:]
		state := t.conns[pc]
		t.mu.Unlock()
		if state == nil {
			continue
		}
		t.applySample(pc, state, true)
	}
}

type peerTrafficSnapshot struct {
	received             [trafficClassCount]uint64
	sent                 [trafficClassCount]uint64
	publicUploadRequests [trafficClassCount]uint64
}

func (t *peerTrafficTracker) collect() peerTrafficSnapshot {
	var snap peerTrafficSnapshot
	if t == nil {
		return snap
	}
	t.sampleAll()
	t.mu.Lock()
	snap.received = t.received
	snap.sent = t.sent
	t.mu.Unlock()
	for i := range snap.publicUploadRequests {
		snap.publicUploadRequests[i] = t.publicUploadRequests[i].Load()
	}
	return snap
}

// Close stops the close-sampling worker and waits for it to exit. Later callbacks are ignored.
func (t *peerTrafficTracker) Close() error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		close(t.done)
		t.mu.Unlock()
	})
	t.wg.Wait()
	t.sampleMu.Lock()
	t.mu.Lock()
	t.conns = make(map[*torrent.PeerConn]*trafficConnState)
	t.pendingClose = nil
	t.mu.Unlock()
	t.sampleMu.Unlock()
	return nil
}

const (
	expvarMetricName = "go_expvar"
	expvarMetricHelp = "All expvars"
)

var expvarBaseDesc = prometheus.NewDesc(expvarMetricName, expvarMetricHelp, nil, nil)

// expvarCollector exposes expvar variables in the same go_expvar shape as
// missinggo/v2/expvar-prometheus, but filters unsafe variables before parsing or traversing them.
// The mutex serializes concurrent scrapes because the per-depth descriptor cache is mutable.
type expvarCollector struct {
	mu    sync.Mutex
	descs map[int]*prometheus.Desc
}

func newExpvarCollector() *expvarCollector {
	return &expvarCollector{descs: make(map[int]*prometheus.Desc)}
}

// safeExpvar reports whether a top-level expvar may be exported. memstats is intentionally omitted
// like missinggo does. mseCryptoProvides is excluded because peers choose its keys permanently, so
// exporting it would create unbounded Prometheus label cardinality.
func safeExpvar(key string) bool {
	switch key {
	case "memstats", "mseCryptoProvides":
		return false
	default:
		return true
	}
}

func (c *expvarCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- expvarBaseDesc
}

func (c *expvarCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	expvar.Do(func(kv expvar.KeyValue) {
		if !safeExpvar(kv.Key) {
			return
		}
		expvarVisitor{
			emit: func(m prometheus.Metric) {
				ch <- m
			},
			labelValues: []string{kv.Key},
			descs:       c.descs,
		}.collectVar(kv.Value)
	})
}

// expvarMap is the read interface implemented by expvar.Map and embedded map types such as the
// fork's boundedExpvarMap.
type expvarMap interface {
	Do(func(expvar.KeyValue))
}

// safeTorrentChildKey filters dynamic torrent-map keys before the child value is serialized or
// traversed. peerconn.go creates one "Extended messages written for protocol %q" key per remote
// peer extension name, which would otherwise add permanent unbounded peer-controlled labels to
// go_expvar. Other torrent counters, including holepunch counters whose components are bounded
// (byte message type, IPv4/IPv6 family, fixed direction), remain exported.
func safeTorrentChildKey(key string) bool {
	return !strings.HasPrefix(key, "Extended messages written for protocol ")
}

func safeExpvarChildKey(parent []string, key string) bool {
	if len(parent) == 1 && parent[0] == "torrent" {
		return safeTorrentChildKey(key)
	}
	return true
}

func expvarLabels(n int) []string {
	labels := make([]string, n)
	for i := range labels {
		labels[i] = "key" + strconv.Itoa(i)
	}
	return labels
}

// expvarVisitor walks one exported expvar, adding one label per nested map key or array index.
type expvarVisitor struct {
	emit        func(prometheus.Metric)
	labelValues []string
	descs       map[int]*prometheus.Desc
}

func (v expvarVisitor) desc() *prometheus.Desc {
	d, ok := v.descs[len(v.labelValues)]
	if !ok {
		d = prometheus.NewDesc(expvarMetricName, "", expvarLabels(len(v.labelValues)), nil)
		v.descs[len(v.labelValues)] = d
	}
	return d
}

func (v expvarVisitor) newMetric(value float64) {
	v.emit(prometheus.MustNewConstMetric(v.desc(), prometheus.UntypedValue, value, v.labelValues...))
}

func (v expvarVisitor) metricError(err error) {
	v.emit(prometheus.NewInvalidMetric(v.desc(), err))
}

func (v expvarVisitor) withLabelValue(value string) expvarVisitor {
	v.labelValues = append(v.labelValues, value)
	return v
}

func (v expvarVisitor) collectJSONValue(value interface{}) {
	switch value := value.(type) {
	case float64:
		v.newMetric(value)
	case map[string]interface{}:
		for key, child := range value {
			v.withLabelValue(key).collectJSONValue(child)
		}
	case bool:
		if value {
			v.newMetric(1)
		} else {
			v.newMetric(0)
		}
	case string:
		v.emit(prometheus.MustNewConstMetric(
			prometheus.NewDesc(expvarMetricName, "", append(expvarLabels(len(v.labelValues)), "value"), nil),
			prometheus.UntypedValue,
			1,
			append(v.labelValues, value)...,
		))
	case []interface{}:
		for i, child := range value {
			v.withLabelValue(strconv.Itoa(i)).collectJSONValue(child)
		}
	default:
		v.metricError(fmt.Errorf("unhandled json value type %T", value))
	}
}

func (v expvarVisitor) collectVar(variable expvar.Var) {
	// Traverse expvar maps natively so unsafe child keys can be skipped before their values or the
	// containing map are serialized. Only leaf values and non-map vars go through JSON decoding.
	if m, ok := variable.(expvarMap); ok {
		m.Do(func(child expvar.KeyValue) {
			if !safeExpvarChildKey(v.labelValues, child.Key) {
				return
			}
			v.withLabelValue(child.Key).collectVar(child.Value)
		})
		return
	}
	var value interface{}
	if err := json.Unmarshal([]byte(variable.String()), &value); err != nil {
		v.metricError(fmt.Errorf("error unmarshaling Var json: %w", err))
		return
	}
	v.collectJSONValue(value)
}

type relayMetricDescs struct {
	bufferUsed           *prometheus.Desc
	bufferCapacity       *prometheus.Desc
	bufferReserved       *prometheus.Desc
	bufferPinned         *prometheus.Desc
	bufferFree           *prometheus.Desc
	bufferPieces         *prometheus.Desc
	bufferOpenTorrents   *prometheus.Desc
	masterPieceDemand    *prometheus.Desc
	activeLeases         *prometheus.Desc
	expiredLeases        *prometheus.Desc
	peerTrafficBytes     *prometheus.Desc
	publicUploadRequests *prometheus.Desc
}

type relayCollector struct {
	buffer    *pieceBuffer
	scheduler *demandScheduler
	registry  *torrentRegistry
	traffic   *peerTrafficTracker
	descs     relayMetricDescs
}

func newRelayCollector(buffer *pieceBuffer, scheduler *demandScheduler, registry *torrentRegistry, traffic *peerTrafficTracker) *relayCollector {
	return &relayCollector{
		buffer:    buffer,
		scheduler: scheduler,
		registry:  registry,
		traffic:   traffic,
		descs: relayMetricDescs{
			bufferUsed:           prometheus.NewDesc("btr_buffer_used_bytes", "Piece buffer bytes charged to admitted pieces.", nil, nil),
			bufferCapacity:       prometheus.NewDesc("btr_buffer_capacity_bytes", "Fixed piece buffer capacity in bytes.", nil, nil),
			bufferReserved:       prometheus.NewDesc("btr_buffer_reserved_bytes", "Piece buffer bytes charged to admitted incomplete pieces.", nil, nil),
			bufferPinned:         prometheus.NewDesc("btr_buffer_pinned_bytes", "Piece buffer bytes held by active piece readers.", nil, nil),
			bufferFree:           prometheus.NewDesc("btr_buffer_free_bytes", "Piece buffer bytes not currently charged.", nil, nil),
			bufferPieces:         prometheus.NewDesc("btr_buffer_pieces", "Pieces currently admitted to the piece buffer.", nil, nil),
			bufferOpenTorrents:   prometheus.NewDesc("btr_buffer_open_torrents", "Torrent storage handles open in the piece buffer.", nil, nil),
			masterPieceDemand:    prometheus.NewDesc("btr_master_piece_demand_pieces", "Pieces missing from at least one connected master.", nil, nil),
			activeLeases:         prometheus.NewDesc("btr_active_leases", "Registered torrent sessions with unexpired leases.", nil, nil),
			expiredLeases:        prometheus.NewDesc("btr_leases_expired_total", "Torrent session leases that have expired.", nil, nil),
			peerTrafficBytes:     prometheus.NewDesc("btr_peer_traffic_bytes_total", "Peer-wire bytes by bounded peer class and direction.", []string{"class", "direction"}, nil),
			publicUploadRequests: prometheus.NewDesc("btr_public_upload_requests_total", "Piece upload Request messages observed from public peer classes before protocol validation; production policy denies uploads to these classes.", []string{"class"}, nil),
		},
	}
}

func (c *relayCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{
		c.descs.bufferUsed,
		c.descs.bufferCapacity,
		c.descs.bufferReserved,
		c.descs.bufferPinned,
		c.descs.bufferFree,
		c.descs.bufferPieces,
		c.descs.bufferOpenTorrents,
		c.descs.masterPieceDemand,
		c.descs.activeLeases,
		c.descs.expiredLeases,
		c.descs.peerTrafficBytes,
		c.descs.publicUploadRequests,
	} {
		ch <- desc
	}
}

func (c *relayCollector) Collect(ch chan<- prometheus.Metric) {
	stats := BufferStats{}
	if c.buffer != nil {
		stats = c.buffer.Stats()
	}
	ch <- prometheus.MustNewConstMetric(c.descs.bufferUsed, prometheus.GaugeValue, float64(stats.UsedBytes))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferCapacity, prometheus.GaugeValue, float64(stats.CapacityBytes))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferReserved, prometheus.GaugeValue, float64(stats.ReservedBytes))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferPinned, prometheus.GaugeValue, float64(stats.PinnedBytes))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferFree, prometheus.GaugeValue, float64(stats.FreeBytes))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferPieces, prometheus.GaugeValue, float64(stats.Pieces))
	ch <- prometheus.MustNewConstMetric(c.descs.bufferOpenTorrents, prometheus.GaugeValue, float64(stats.OpenTorrents))

	var demand int64
	if c.scheduler != nil {
		demand = c.scheduler.demandPieceCount()
	}
	ch <- prometheus.MustNewConstMetric(c.descs.masterPieceDemand, prometheus.GaugeValue, float64(demand))

	var active int
	var expired uint64
	if c.registry != nil {
		active, expired = c.registry.leaseMetrics()
	}
	ch <- prometheus.MustNewConstMetric(c.descs.activeLeases, prometheus.GaugeValue, float64(active))
	ch <- prometheus.MustNewConstMetric(c.descs.expiredLeases, prometheus.CounterValue, float64(expired))

	traffic := c.traffic.collect()
	for i := 0; i < trafficClassCount; i++ {
		class := trafficClassLabels[i]
		ch <- prometheus.MustNewConstMetric(c.descs.peerTrafficBytes, prometheus.CounterValue, float64(traffic.received[i]), class, "received")
		ch <- prometheus.MustNewConstMetric(c.descs.peerTrafficBytes, prometheus.CounterValue, float64(traffic.sent[i]), class, "sent")
		if i != trafficClassMaster {
			ch <- prometheus.MustNewConstMetric(c.descs.publicUploadRequests, prometheus.CounterValue, float64(traffic.publicUploadRequests[i]), class)
		}
	}
}

type relayMetrics struct {
	registry *prometheus.Registry
}

func newRelayMetrics(buffer *pieceBuffer, scheduler *demandScheduler, registry *torrentRegistry, traffic *peerTrafficTracker) (*relayMetrics, error) {
	reg := prometheus.NewRegistry()
	if err := reg.Register(newExpvarCollector()); err != nil {
		return nil, fmt.Errorf("register expvar collector: %w", err)
	}
	if err := reg.Register(newRelayCollector(buffer, scheduler, registry, traffic)); err != nil {
		return nil, fmt.Errorf("register relay collector: %w", err)
	}
	return &relayMetrics{registry: reg}, nil
}

func (m *relayMetrics) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	return mux
}

func newMetricsServer(metrics *relayMetrics) *http.Server {
	return &http.Server{
		Handler:           metrics.handler(),
		ReadHeaderTimeout: controlReadHeaderTimeout,
		ReadTimeout:       controlReadTimeout,
		WriteTimeout:      controlWriteTimeout,
		IdleTimeout:       controlIdleTimeout,
		MaxHeaderBytes:    controlMaxHeaderBytes,
	}
}
