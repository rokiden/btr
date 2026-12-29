package main

import (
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

	"github.com/anacrolix/torrent"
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

// bitfieldSummary describes the decoded bits of a BITFIELD. The bits are the wire bits, which may include spare
// bits past the torrent's piece count. The count is not known in a callback, so it is not reported.
type bitfieldSummary struct {
	decodedBits int
	setBits     int
	bitmapHex   string
	haveRanges  string
}

func summarizeBitfield(bits []bool) bitfieldSummary {
	packed := make([]byte, (len(bits)+7)/8)
	set := 0
	for i, hasPiece := range bits {
		if hasPiece {
			set++
			packed[i/8] |= byte(1 << (7 - uint(i%8)))
		}
	}
	return bitfieldSummary{
		decodedBits: len(bits),
		setBits:     set,
		bitmapHex:   hex.EncodeToString(packed),
		haveRanges:  formatPieceRanges(bits, true),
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

// logPeerBitfield logs a BITFIELD's decoded wire bits. It does not claim a piece count.
func logPeerBitfield(description string, bits []bool) {
	summary := summarizeBitfield(bits)
	log.Printf("peer bitfield: %s decoded_bits=%d set_bits=%d have_ranges=%s bitmap_hex=%s",
		description, summary.decodedBits, summary.setBits, summary.haveRanges, summary.bitmapHex)
}

// peerDescription describes a connection from its own fields. It is called from callbacks, which may hold library
// locks, so it must not call methods on the connection's torrent. The info hash is therefore not included; the
// CompletedHandshake line logs it.
func peerDescription(pc *torrent.PeerConn) string {
	class := pc.PeerClass()
	if class == "" {
		class = "unassigned"
	}
	return fmt.Sprintf("remote=%s peer_id=%x client=%v network=%s class=%s source=%s",
		pc.RemoteAddr,
		pc.PeerID[:],
		pc.PeerClientName.Load(),
		pc.Network,
		class,
		pc.Discovery,
	)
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

// newClientConfig returns the torrent client configuration. Peers are classified by masters (see
// peer_class.go): masters may receive availability and piece uploads, and every other peer is swarm
// and receives neither. Per-torrent piece downloads are enabled by the demand scheduler after
// metadata; piece priorities are gated by connected-master demand and buffer capacity.
//
// TCP, uTP, trackers, DHT, and PEX are enabled so registered sessions can discover public sources
// and obtain metadata. The library's built-in TCP listener stays disabled because incoming TCP
// handshakes must pass through admissionListener; newRelayClient adds TCP dialers for outgoing
// connections. uTP and DHT share the client's UDP socket, configured by configureClientListen.
//
// The global peer-data limiters are not set here; startApp applies them with wireGlobalRateLimits.
func newClientConfig(dataDir string, masters []*net.IPNet, clientDebug, wireDebug bool) *torrent.ClientConfig {
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.AcceptPeerConnections = true
	cfg.AlwaysWantConns = true
	// Incoming TCP is handled by admissionListener, not the library's TCP listener.
	cfg.DisableTCP = true
	cfg.DisableUTP = false
	cfg.NoDHT = false
	cfg.DisableTrackers = false
	cfg.NoDefaultPortForwarding = true
	// The library's built-in UDP socket dials uTP; newRelayClient adds the TCP dialers.
	cfg.DialForPeerConns = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.DisablePEX = false
	// The admission listener already bounds pending handshakes by source class. Leave the library's
	// /24-wide accept limiter disabled: one aborted or unregistered handshake would otherwise reject
	// every incoming connection from that /24, including a master, for 15 minutes.
	cfg.DisableAcceptRateLimiting = true
	cfg.ListenPort = 0
	cfg.PeerClassRules = peerClassRules(masters)
	cfg.PeerClassPolicies = peerClassPolicies()
	// The relay downloads only for connected masters, but the fork's upload-ratio limit would still
	// stop uploads to a master after about 100 KiB. Seeding lifts that limit; the class policy still
	// gates every peer.
	cfg.Seed = true
	// Keep peer connections until the relay's own completion teardown. This is a client-wide setting
	// for all peer classes, not master-only; it preserves the final master report so the scheduler
	// can observe that every master has every piece before dropping the session, especially for the
	// last master's final HAVE.
	cfg.DropMutuallyCompletePeers = false
	cfg.Debug = clientDebug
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
	// Runs before the library applies msg, possibly while it holds library locks. It reads only the message and the
	// connection's own fields.
	cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
		if !wireDebug {
			return
		}
		if msg.Type == pp.Bitfield {
			logPeerBitfield(peerDescription(pc), msg.Bitfield)
			return
		}
		log.Printf("peer-wire message: %s type=%s keepalive=%t index=%d begin=%d length=%d payload_bytes=%d",
			peerDescription(pc), msg.Type, msg.Keepalive, msg.Index, msg.Begin, msg.Length,
			len(msg.Piece)+len(msg.ExtendedPayload))
	}

	return cfg
}

func main() {
	cfg, err := ParseConfig(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		os.Exit(0)
	}
	var parseErr flagParseError
	if errors.As(err, &parseErr) {
		os.Exit(2) // the flag package has already printed the error and usage
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "btr: invalid configuration: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	err = run(ctx, cfg, "")
	stop()
	if err != nil {
		log.Printf("exiting: %v", err)
		os.Exit(1)
	}
}
