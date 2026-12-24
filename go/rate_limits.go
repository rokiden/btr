package main

import (
	"fmt"
	"math"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"
)

// minDownloadBurst is the smallest download burst. It is the fork's default floor for download limiters
// (defaultMinDownloadRateLimiterBurst in rate.go), so the relay's download limit matches the library default.
const minDownloadBurst = 1 << 20

// wireGlobalRateLimits sets clientCfg's download and upload limiters to one limiter per direction. Every
// peer connection of the client shares them: the download limiter charges all bytes read from peer
// connections, and the upload limiter charges each piece chunk sent to a peer. Rates are bytes per second.
// The relay has no per-class limiters.
//
// Burst sizing follows the fork's limiter semantics (see config.go and peerconn.go):
//
//   - Upload: the fork reserves each sent chunk in one call. A reservation larger than the burst fails, and
//     the fork panics. The fork also rejects a peer request longer than the upload burst. The burst is
//     therefore clientCfg.MaxAllocPeerRequestDataPerConn, the largest request the fork accepts from a peer.
//   - Download: the fork truncates each read to the burst before reserving it, so a burst that is smaller
//     than a message slows reads but cannot fail. The burst is one second of rate, with a floor of
//     minDownloadBurst.
//
// Tracker and DHT traffic is not charged to these limiters. Tracker announces use the client's HTTP and
// UDP tracker clients, and DHT uses the shared UDP socket. Neither goes through the peer-connection reader
// or the piece sender. On error, clientCfg is unchanged.
func wireGlobalRateLimits(clientCfg *torrent.ClientConfig, downloadBytesPerSec, uploadBytesPerSec int64) (down, up *rate.Limiter, err error) {
	if downloadBytesPerSec <= 0 {
		return nil, nil, fmt.Errorf("download rate must be positive, got %d bytes/sec", downloadBytesPerSec)
	}
	if uploadBytesPerSec <= 0 {
		return nil, nil, fmt.Errorf("upload rate must be positive, got %d bytes/sec", uploadBytesPerSec)
	}
	maxPeerChunk := clientCfg.MaxAllocPeerRequestDataPerConn
	if maxPeerChunk <= 0 {
		return nil, nil, fmt.Errorf("largest peer request must be positive, got %d bytes", maxPeerChunk)
	}
	downloadBurst := max(minDownloadBurst, int(min(downloadBytesPerSec, math.MaxInt)))

	down = rate.NewLimiter(rate.Limit(downloadBytesPerSec), downloadBurst)
	up = rate.NewLimiter(rate.Limit(uploadBytesPerSec), maxPeerChunk)
	clientCfg.DownloadRateLimiter = down
	clientCfg.UploadRateLimiter = up
	return down, up, nil
}
