# btr

A Go VPS-side BitTorrent relay that helps a home qBittorrent client obtain missing torrent pieces. The home controller registers each torrent, its tracker tiers, and an expiring lease through the control API **before** asking qBittorrent to connect. Incoming BitTorrent handshakes never create sessions.

Peers whose source IP is in `-allow` are masters: they receive piece availability and may download buffered pieces. Other peers are swarm sources: they may provide downloads but receive no piece availability or piece data. The relay downloads only pieces missing from at least one connected master into a strictly bounded disk-backed buffer, then drops the session once all connected masters have every piece or the lease expires.

## Requirements

- Linux with a filesystem supporting `fallocate`, `flock` on directories, and kernel `statx` mount IDs
- Go 1.26.12 or newer (for source builds)
- An existing, dedicated, writable `-data-dir`; startup removes all of its contents

The build uses the `anacrolix/torrent` fork pinned in `go.mod` (`github.com/rokiden/anacrolix-torrent`, branch `feat/per-class-seeding`, commit `792ec9ae15dd5aea4946fc4ed32831f64fb0da22`) for per-class peer seeding controls. No sibling checkout is required.

## Build and run

```sh
go build -o btr ./cmd/btr
install -d -m 0700 /var/lib/btr
./btr -listen 10.89.0.1:51413 \
  -api-listen 10.89.0.1:51414 \
  -data-dir /var/lib/btr \
  -allow 10.89.0.209/32
```

`go run ./cmd/btr -h` prints flag usage and exits 0.

Configuration flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-listen` | required | BitTorrent TCP listen address (`IP:port`; also UDP for uTP/DHT) |
| `-api-listen` | required | WireGuard-only control API listen address |
| `-data-dir` | required | Existing dedicated directory for `cache.bin` and completion DB; cleaned at startup |
| `-metrics-listen` | `127.0.0.1:9100` | Prometheus metrics bind address |
| `-allow` | `127.0.0.1/32,::1/128` | Comma-separated master CIDRs (also control API allowlist) |
| `-max-torrents` | `8` | Maximum active torrent sessions |
| `-handshake-timeout` | `5s` | Incoming handshake inspection deadline |
| `-max-buffer-bytes` | `268435456` | Hard cap on disk-backed piece buffer |
| `-global-download-bytes-per-sec` | `26214400` | Global peer download limit |
| `-global-upload-bytes-per-sec` | `52428800` | Global master upload limit |
| `-debug` | `false` | Enable anacrolix debug logs |
| `-wire-debug` | `false` | Log each peer-wire message without payload contents |

See [docs/operations.md](docs/operations.md) for complete flag validation, storage, security, control API, metrics, and teardown behavior.

## Container

```sh
docker build -t btr .
# or: podman build -t localhost/btr .

mkdir -p ./data
docker run -d --name btr --restart unless-stopped --network host \
  -v "$(pwd)/data:/data" btr \
  -listen 0.0.0.0:51413 \
  -api-listen 10.20.0.1:51414 \
  -data-dir /data \
  -allow 10.20.0.2/32 \
  -metrics-listen 127.0.0.1:9100
```

The image is `scratch` with the static `btr` binary, CA certificates for HTTPS trackers, and a `/data` volume. Runtime settings are passed as flags. Run the container with your chosen non-root UID/GID and make the mounted data directory writable by that user.

## Control API

`PUT /torrents/<hash>` on `-api-listen` registers or renews a session. Requests from outside `-allow` are rejected with `403`. There is no `DELETE`; stop renewing the lease to end a session.

```sh
H=0123456789abcdef0123456789abcdef01234567
curl -sS -X PUT -H 'Content-Type: application/json' \
  --data '{"trackers":[["https://tracker.example/announce"]],"lease_seconds":300}' \
  http://10.89.0.1:51414/torrents/$H
```

The home controller must wait for a `2xx` response before calling qBittorrent's `addPeers`.

## Documentation

- [docs/operations.md](docs/operations.md) — operations, configuration, API contract, metrics
- [docs/design.md](docs/design.md) — current relay design brief
- [docs/dev/](docs/dev/) — historical planning and research notes

## Development

```sh
go test ./...
go test -race ./...
go vet ./...
```

## License

[MIT](LICENSE)
