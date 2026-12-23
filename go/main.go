package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
)

const (
	protocolName  = "BitTorrent protocol"
	protocolLen   = 19
	handshakeLen  = 68
	infoHashStart = 28
	infoHashEnd   = 48
	peerIDStart   = 48
	peerIDEnd     = 68
)

type replayConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *replayConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

type registeringListener struct {
	net.Listener
	client       *torrent.Client
	allowedPeers []*net.IPNet
	maxTorrents  int
	handshakeTTL time.Duration
	known        map[metainfo.Hash]struct{}
}

func (l *registeringListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}

		remote := conn.RemoteAddr().String()
		log.Printf("tcp accepted: remote=%s local=%s", remote, conn.LocalAddr())
		if !l.peerAllowed(conn.RemoteAddr()) {
			log.Printf("rejecting non-master peer %s", remote)
			conn.Close()
			continue
		}
		if err := conn.SetReadDeadline(time.Now().Add(l.handshakeTTL)); err != nil {
			log.Printf("%s: set handshake deadline: %v", remote, err)
			conn.Close()
			continue
		}

		reader := bufio.NewReaderSize(conn, 4096)
		first, err := reader.Peek(1)
		if err != nil {
			log.Printf("%s: read initial byte failed: %v", remote, err)
			conn.Close()
			continue
		}
		log.Printf("%s: initial peer byte=0x%02x", remote, first[0])

		if first[0] == protocolLen {
			handshake, err := reader.Peek(handshakeLen)
			if err != nil {
				log.Printf("%s: incomplete plaintext handshake: %v", remote, err)
				conn.Close()
				continue
			}
			if string(handshake[1:1+protocolLen]) != protocolName {
				log.Printf("%s: invalid plaintext BitTorrent protocol name", remote)
				conn.Close()
				continue
			}

			var infoHash metainfo.Hash
			copy(infoHash[:], handshake[infoHashStart:infoHashEnd])
			if _, ok := l.known[infoHash]; !ok {
				if len(l.known) >= l.maxTorrents {
					log.Printf("%s: rejecting new torrent %x: active torrent limit reached", remote, infoHash)
					conn.Close()
					continue
				}
				l.client.AddTorrentOpt(torrent.AddTorrentOpts{
					InfoHash:             infoHash,
					DisallowDataDownload: true,
					DisallowDataUpload:   true,
					DeferStorageOpen:     true,
				})
				l.known[infoHash] = struct{}{}
				log.Printf("torrent registered: hash=%x source=%s active=%d/%d", infoHash, remote, len(l.known), l.maxTorrents)
			} else {
				log.Printf("torrent already registered: hash=%x source=%s", infoHash, remote)
			}
			log.Printf("plaintext handshake parsed: remote=%s info_hash=%x peer_id=%x reserved=%x",
				remote,
				infoHash,
				handshake[peerIDStart:peerIDEnd],
				handshake[20:28],
			)
		} else {
			// With known torrent hashes, anacrolix can try the MSE handshake itself.
			log.Printf("%s: non-plaintext first byte %02x; passing connection to torrent client", remote, first[0])
		}

		if err := conn.SetDeadline(time.Time{}); err != nil {
			log.Printf("%s: clear handshake deadline failed: %v", remote, err)
			conn.Close()
			continue
		}
		log.Printf("handoff to anacrolix: remote=%s buffered=%d", remote, reader.Buffered())
		return &replayConn{Conn: conn, reader: reader}, nil
	}
}

type bitfieldSummary struct {
	pieces        int
	have          int
	bitmapHex     string
	haveRanges    string
	missingRanges string
}

func summarizeBitfield(bits []bool) bitfieldSummary {
	packed := make([]byte, (len(bits)+7)/8)
	have := 0
	for i, hasPiece := range bits {
		if hasPiece {
			have++
			packed[i/8] |= byte(1 << (7 - uint(i%8)))
		}
	}
	return bitfieldSummary{
		pieces:        len(bits),
		have:          have,
		bitmapHex:     hex.EncodeToString(packed),
		haveRanges:    formatPieceRanges(bits, true),
		missingRanges: formatPieceRanges(bits, false),
	}
}

func formatPieceRanges(bits []bool, have bool) string {
	var ranges []string
	start := -1
	for i := 0; i <= len(bits); i++ {
		matches := i < len(bits) && bits[i] == have
		if matches {
			if start < 0 {
				start = i
			}
			continue
		}
		if start >= 0 {
			end := i - 1
			if start == end {
				ranges = append(ranges, fmt.Sprint(start))
			} else {
				ranges = append(ranges, fmt.Sprintf("%d-%d", start, end))
			}
			start = -1
		}
	}
	if len(ranges) == 0 {
		return "-"
	}
	return strings.Join(ranges, ",")
}

func logPeerBitfield(description string, bits []bool, decodedBits int) {
	summary := summarizeBitfield(bits)
	log.Printf("peer bitfield: %s pieces=%d decoded_bits=%d have=%d missing=%d have_ranges=%s missing_ranges=%s bitmap_hex=%s",
		description, summary.pieces, decodedBits, summary.have,
		summary.pieces-summary.have, summary.haveRanges, summary.missingRanges, summary.bitmapHex)
}

func peerDescription(pc *torrent.PeerConn) string {
	infoHash := "unknown"
	if tor := pc.Torrent(); tor != nil {
		infoHash = fmt.Sprintf("%x", tor.InfoHash())
	}
	return fmt.Sprintf("remote=%s hash=%s peer_id=%x client=%v network=%s source=%s",
		pc.RemoteAddr,
		infoHash,
		pc.PeerID[:],
		pc.PeerClientName.Load(),
		pc.Network,
		pc.Discovery,
	)
}

func (l *registeringListener) peerAllowed(addr net.Addr) bool {
	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok {
		return false
	}
	for _, network := range l.allowedPeers {
		if network.Contains(tcpAddr.IP) {
			return true
		}
	}
	return false
}

func parseCIDRs(value string) ([]*net.IPNet, error) {
	var networks []*net.IPNet
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		_, network, err := net.ParseCIDR(item)
		if err != nil {
			return nil, fmt.Errorf("invalid allowed peer CIDR %q: %w", item, err)
		}
		networks = append(networks, network)
	}
	if len(networks) == 0 {
		return nil, errors.New("at least one allowed peer CIDR is required")
	}
	return networks, nil
}

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:6881", "TCP address to listen on")
	allowed := flag.String("allow", "127.0.0.1/32,::1/128", "comma-separated master peer CIDRs allowed to register hashes")
	maxTorrents := flag.Int("max-torrents", 8, "maximum distinct hashes registered from incoming peers")
	handshakeTTL := flag.Duration("handshake-timeout", 5*time.Second, "maximum time to inspect an incoming handshake")
	clientDebug := flag.Bool("debug", false, "enable anacrolix debug logs")
	wireDebug := flag.Bool("wire-debug", false, "log each peer-wire message without payload contents")
	flag.Parse()

	if *maxTorrents < 1 {
		log.Fatal("-max-torrents must be at least 1")
	}
	if *handshakeTTL <= 0 {
		log.Fatal("-handshake-timeout must be positive")
	}
	allowedPeers, err := parseCIDRs(*allowed)
	if err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}
	dataDir, err := os.MkdirTemp("", "btr-go-peer-")
	if err != nil {
		listener.Close()
		log.Fatal(err)
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.AcceptPeerConnections = true
	cfg.AlwaysWantConns = true
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DialForPeerConns = false
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.DisablePEX = true
	cfg.DisableAcceptRateLimiting = false
	cfg.Debug = *clientDebug
	cfg.Callbacks.CompletedHandshake = func(pc *torrent.PeerConn, infoHash torrent.InfoHash) {
		log.Printf("BitTorrent handshake complete: remote=%s hash=%x peer_id=%x reserved=%x network=%s",
			pc.RemoteAddr, infoHash, pc.PeerID[:], pc.PeerExtensionBytes[:], pc.Network)
	}
	cfg.Callbacks.PeerConnAdded = append(cfg.Callbacks.PeerConnAdded, func(pc *torrent.PeerConn) {
		log.Printf("peer connection active: %s extensions=%x",
			peerDescription(pc), pc.PeerExtensionBytes[:])
	})
	cfg.Callbacks.ReadExtendedHandshake = func(pc *torrent.PeerConn, msg *pp.ExtendedHandshakeMessage) {
		log.Printf("extended handshake received: %s client_version=%q reqq=%d metadata_size=%d encryption=%t extensions=%v",
			peerDescription(pc), msg.V, msg.Reqq, msg.MetadataSize, msg.Encryption, msg.M)
	}
	cfg.Callbacks.PeerConnClosed = func(pc *torrent.PeerConn) {
		log.Printf("peer connection closed: %s", peerDescription(pc))
	}
	cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
		if !*wireDebug {
			return
		}
		if msg.Type == pp.Bitfield {
			bits := append([]bool(nil), msg.Bitfield...)
			decodedBits := len(bits)
			description := peerDescription(pc)
			tor := pc.Torrent()
			if tor != nil {
				if count := int(tor.NumPieces()); count > 0 {
					if count > len(bits) {
						log.Printf("peer bitfield length mismatch: %s pieces=%d decoded_bits=%d", description, count, decodedBits)
						return
					}
					logPeerBitfield(description, bits[:count], decodedBits)
					return
				}
			}

			raw := summarizeBitfield(bits)
			log.Printf("peer bitfield awaiting metadata: %s decoded_bits=%d bitmap_hex=%s",
				description, decodedBits, raw.bitmapHex)
			if tor != nil {
				go func(tor *torrent.Torrent, description string, bits []bool, decodedBits int) {
					timer := time.NewTimer(30 * time.Second)
					defer timer.Stop()
					select {
					case <-tor.GotInfo():
						count := int(tor.NumPieces())
						if count <= 0 {
							return
						}
						if count > len(bits) {
							log.Printf("peer bitfield length mismatch: %s pieces=%d decoded_bits=%d", description, count, decodedBits)
							return
						}
						logPeerBitfield(description, bits[:count], decodedBits)
					case <-timer.C:
						log.Printf("peer bitfield metadata timeout: %s decoded_bits=%d", description, decodedBits)
					}
				}(tor, description, bits, decodedBits)
			}
			return
		}
		log.Printf("peer-wire message: %s type=%s keepalive=%t index=%d begin=%d length=%d payload_bytes=%d",
			peerDescription(pc), msg.Type, msg.Keepalive, msg.Index, msg.Begin, msg.Length,
			len(msg.Piece)+len(msg.ExtendedPayload))
	}

	client, err := torrent.NewClient(cfg)
	if err != nil {
		listener.Close()
		os.RemoveAll(dataDir)
		log.Fatal(err)
	}

	incoming := &registeringListener{
		Listener:     listener,
		client:       client,
		allowedPeers: allowedPeers,
		maxTorrents:  *maxTorrents,
		handshakeTTL: *handshakeTTL,
		known:        make(map[metainfo.Hash]struct{}),
	}
	client.AddListener(incoming)

	log.Printf("listening on %s; only %s may register hashes; piece upload/download and discovery are disabled",
		listener.Addr(), *allowed)
	log.Printf("plaintext peer handshakes are inspected and replayed into anacrolix; known-hash MSE connections are delegated to it")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	for _, err := range client.Close() {
		log.Printf("client shutdown: %v", err)
	}
	if err := incoming.Close(); err != nil {
		log.Printf("listener shutdown: %v", err)
	}
	if err := os.RemoveAll(dataDir); err != nil {
		log.Printf("temporary storage cleanup: %v", err)
	}
}
