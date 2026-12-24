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
	"time"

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
	class := pc.PeerClass()
	if class == "" {
		class = "unassigned"
	}
	return fmt.Sprintf("remote=%s hash=%s peer_id=%x client=%v network=%s class=%s source=%s",
		pc.RemoteAddr,
		infoHash,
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
// and receives neither. Piece downloads stay disabled per torrent until Step 11.
//
// TCP, uTP, trackers, DHT, and PEX are enabled so registered sessions can discover public sources
// and obtain metadata. The library's built-in TCP listener stays disabled because incoming TCP
// handshakes must pass through knownHashListener; newRelayClient adds TCP dialers for outgoing
// connections. uTP and DHT share the client's UDP socket, configured by configureClientListen.
//
// The global peer-data limiters are not set here; startApp applies them with wireGlobalRateLimits.
func newClientConfig(dataDir string, masters []*net.IPNet, clientDebug, wireDebug bool) *torrent.ClientConfig {
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.AcceptPeerConnections = true
	cfg.AlwaysWantConns = true
	// Incoming TCP is handled by knownHashListener, not the library's TCP listener.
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
	cfg.DisableAcceptRateLimiting = false
	cfg.ListenPort = 0
	cfg.PeerClassRules = peerClassRules(masters)
	cfg.PeerClassPolicies = peerClassPolicies()
	// The relay never downloads (Step 11), so the fork's upload-ratio limit would stop uploads to each
	// master after about 100 KiB. Seeding lifts that limit; the class policy still gates every peer.
	cfg.Seed = true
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
	cfg.Callbacks.ReadMessage = func(pc *torrent.PeerConn, msg *pp.Message) {
		if !wireDebug {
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
		fmt.Fprintf(os.Stderr, "btr-go-peer: invalid configuration: %v\n", err)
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
