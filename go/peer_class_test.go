package main

import (
	"net"
	"testing"

	"github.com/anacrolix/torrent"
)

const (
	testMasterClass torrent.PeerClass = "master"
	testSwarmClass  torrent.PeerClass = "swarm"
)

// peerClassTestConfig returns a loopback-only client config that uses the fork's per-class rules:
// allowlisted masters may receive availability and uploads, and every other peer is swarm class
// with both controls disabled.
func peerClassTestConfig(t *testing.T) *torrent.ClientConfig {
	t.Helper()
	masters, err := parseCIDRs("127.0.0.0/8")
	if err != nil {
		t.Fatal(err)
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
	cfg.PeerClassRules = []torrent.PeerClassRule{
		{
			Class: testMasterClass,
			Match: func(info torrent.PeerClassInfo) bool {
				if info.RemoteAddr() == nil {
					return false
				}
				host, _, err := net.SplitHostPort(info.RemoteAddr().String())
				if err != nil {
					return false
				}
				ip := net.ParseIP(host)
				for _, network := range masters {
					if ip != nil && network.Contains(ip) {
						return true
					}
				}
				return false
			},
		},
		{
			Class: testSwarmClass,
			Match: func(torrent.PeerClassInfo) bool { return true },
		},
	}
	cfg.PeerClassPolicies = map[torrent.PeerClass]torrent.PeerClassPolicy{
		testMasterClass:          {AdvertiseAvailability: true, AllowUploads: true},
		testSwarmClass:           {AdvertiseAvailability: false, AllowUploads: false},
		torrent.PeerClassUnknown: {AdvertiseAvailability: false, AllowUploads: false},
	}
	return cfg
}

// Compile-time check that the fork's per-class accessors and types keep their expected signatures.
var (
	_ func(*torrent.PeerConn) torrent.PeerClass = (*torrent.PeerConn).PeerClass
	_ func() bool                               = torrent.PeerClassInfo{}.Trusted
	_ torrent.PeerClassPolicy                   = torrent.PeerClassPolicy{}
)

func TestPeerClassConfigCreatesClient(t *testing.T) {
	cl, err := torrent.NewClient(peerClassTestConfig(t))
	if err != nil {
		t.Fatalf("NewClient with per-class config: %v", err)
	}
	if errs := cl.Close(); len(errs) != 0 {
		t.Fatalf("client close errors: %v", errs)
	}
}

func TestPeerClassConfigRequiresPolicies(t *testing.T) {
	cfg := peerClassTestConfig(t)
	delete(cfg.PeerClassPolicies, torrent.PeerClassUnknown)
	if cl, err := torrent.NewClient(cfg); err == nil {
		cl.Close()
		t.Fatal("NewClient accepted a config without a PeerClassUnknown policy")
	}

	cfg = peerClassTestConfig(t)
	delete(cfg.PeerClassPolicies, testSwarmClass)
	if cl, err := torrent.NewClient(cfg); err == nil {
		cl.Close()
		t.Fatal("NewClient accepted a config without a policy for a rule class")
	}
}
