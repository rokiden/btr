package main

import (
	"fmt"
	"net"
	"strconv"
	"syscall"

	"github.com/anacrolix/torrent"
)

// configureClientListen makes the torrent client's uTP/DHT UDP socket use the same
// configured address and port as the relay's TCP listener. Keeping the UDP socket on
// the configured port means uTP connections and DHT announcements advertise the
// relay's actual listen port. A specific address binds only its own family; 0.0.0.0
// binds IPv4, while :: attempts both IPv4 and IPv6 where supported.
func configureClientListen(cfg *torrent.ClientConfig, listenAddr string) error {
	host, portText, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return fmt.Errorf("parse listen address %q: %w", listenAddr, err)
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("listen address %q has no IP literal", listenAddr)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("listen address %q has invalid port", listenAddr)
	}

	v4, v6 := udpListenHosts(ip)
	cfg.ListenPacket = func(network, _ string) (net.PacketConn, error) {
		switch network {
		case "udp4":
			if v4 == "" {
				return nil, syscall.EAFNOSUPPORT
			}
			return net.ListenPacket("udp4", net.JoinHostPort(v4, portText))
		case "udp6":
			if v6 == "" {
				return nil, syscall.EAFNOSUPPORT
			}
			return net.ListenPacket("udp6", net.JoinHostPort(v6, portText))
		default:
			return nil, syscall.EAFNOSUPPORT
		}
	}
	return nil
}

// udpListenHosts returns the IPv4 and IPv6 hosts to bind for a configured listen IP.
// A specific address binds only its own family. 0.0.0.0 is the IPv4 wildcard; ::
// attempts both families so peers can connect over either protocol where supported.
func udpListenHosts(ip net.IP) (v4, v6 string) {
	if ip4 := ip.To4(); ip4 != nil {
		if ip4.IsUnspecified() {
			return "0.0.0.0", ""
		}
		return ip4.String(), ""
	}
	if ip.IsUnspecified() {
		return "0.0.0.0", "::"
	}
	return "", ip.String()
}

// newRelayClient creates the torrent client and installs the TCP dialers needed for
// outgoing peer connections. Incoming TCP connections use admissionListener instead of
// the library's TCP listener, so the client disables its built-in TCP socket. The TCP
// dialers restore outgoing TCP connectivity while keeping all incoming TCP handshakes
// behind the source-class admission pools. uTP is handled by the client's shared UDP/DHT socket.
func newRelayClient(cfg *torrent.ClientConfig) (*torrent.Client, error) {
	client, err := torrent.NewClient(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.DisableTCP {
		addRelayTCPDialers(client, cfg)
	}
	return client, nil
}

func addRelayTCPDialers(client *torrent.Client, cfg *torrent.ClientConfig) {
	dialer := &net.Dialer{KeepAlive: -1}
	if !cfg.DisableIPv4 {
		client.AddDialer(torrent.NetworkDialer{Network: "tcp4", Dialer: dialer})
	}
	if !cfg.DisableIPv6 {
		client.AddDialer(torrent.NetworkDialer{Network: "tcp6", Dialer: dialer})
	}
}
