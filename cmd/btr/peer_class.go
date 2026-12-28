package main

import (
	"net"

	"github.com/anacrolix/torrent"
)

// Peer classes. A BitTorrent connection is classified once, after its handshake, from its remote IP:
// an address in the master allowlist is a master, and every other address is swarm. The class fixes
// what the relay may announce to the peer and whether it may receive piece uploads. The control API
// source allowlist is a separate check (control_api.go) and does not use these rules.
const (
	peerClassMaster torrent.PeerClass = "master"
	peerClassSwarm  torrent.PeerClass = "swarm"
)

// peerClassRules returns the rules for the client, in evaluation order: masters first, then a
// catch-all for swarm. A connection that matches neither is PeerClassUnknown, which the policies deny.
func peerClassRules(masters []*net.IPNet) []torrent.PeerClassRule {
	return []torrent.PeerClassRule{
		{
			Class: peerClassMaster,
			Match: func(info torrent.PeerClassInfo) bool {
				return remoteInNetworks(info.RemoteAddr(), masters)
			},
		},
		{
			Class: peerClassSwarm,
			Match: func(torrent.PeerClassInfo) bool { return true },
		},
	}
}

// peerClassPolicies returns the policy for every class. Masters may receive piece availability and
// piece uploads. Swarm and unknown peers receive neither: no bitfield, no HAVE, no allowed-fast set,
// and no unchoke or piece data. Downloads from every class are governed by the torrent, not here.
func peerClassPolicies() map[torrent.PeerClass]torrent.PeerClassPolicy {
	return map[torrent.PeerClass]torrent.PeerClassPolicy{
		peerClassMaster:          {AdvertiseAvailability: true, AllowUploads: true},
		peerClassSwarm:           {AdvertiseAvailability: false, AllowUploads: false},
		torrent.PeerClassUnknown: {AdvertiseAvailability: false, AllowUploads: false},
	}
}

// remoteInNetworks reports whether addr is an IP address contained in one of networks. A missing or
// unparsable address matches nothing, so it is never a master.
func remoteInNetworks(addr torrent.PeerRemoteAddr, networks []*net.IPNet) bool {
	if addr == nil {
		return false
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, network := range networks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}
