# Go hash-on-handshake prototype

A minimal inbound BitTorrent peer using `anacrolix/torrent`. Its custom TCP listener reads the standard 68-byte plaintext handshake, registers the received info hash with the client, then returns the **same buffered connection** to anacrolix. This tests whether dynamic registration can happen before the library handles that connection.

This is a prototype, not the relay. It accepts hash registration only from allowlisted source IPs, caps registered torrents, disables DHT/trackers/uTP and disables piece upload/download. Torrent metadata may still be exchanged. A first MSE/encrypted handshake cannot reveal an unknown hash; non-plaintext connections are passed to anacrolix, which can handle MSE only for hashes already registered.

## Development setup

`go.mod` builds against the local fork of `anacrolix/torrent` that provides the per-class peer APIs (`PeerClassRule`, `PeerClassPolicy`, `PeerConn.PeerClass`). Use Go 1.26.12 or newer and the fork revision `792ec9ae15dd5aea4946fc4ed32831f64fb0da22` (`v1.66.2-9-g792ec9ae`). The module's local replacement is:

```text
replace github.com/anacrolix/torrent => ../../anacrolix-torrent
```

The path is relative to `go/`, so the fork checkout must be a sibling of the repository directory at `../anacrolix-torrent`. From the repository root, verify the expected fork revision and run the checks:

```sh
test "$(git -C ../anacrolix-torrent rev-parse HEAD)" = "792ec9ae15dd5aea4946fc4ed32831f64fb0da22" && \
  (cd go && go test ./... && go vet ./...)
```

The `require` line keeps the upstream version `v1.66.2` as the fork's base version; the replace directive ignores it for building.

## Run

`-listen` and `-api-listen` have no defaults and must be given explicitly as `IP:port` (IP literals only). Set `-api-listen` to a specific IP assigned to the WireGuard interface; validation rejects unspecified addresses but does not verify interface membership. Use `0.0.0.0:port` on `-listen` only if all interfaces are intended. Metrics are configured for `127.0.0.1:9100` by default; the endpoint is added in a later implementation step.

For the current host-network test, the host has `10.89.0.1` on the same network as qBittorrent (`10.89.0.209`). Bind only that interface and allow qBittorrent's source IP:

```sh
./run.sh -listen 10.89.0.1:51413 -api-listen 10.89.0.1:51414 -allow 10.89.0.209/32 -debug -wire-debug
```

`run.sh` builds the relay into a temporary directory under `BTR_TMP_ROOT` (default `/tmp`) and removes it on exit. SIGINT, SIGTERM, and SIGHUP sent to `run.sh` are forwarded to the relay for a clean shutdown.

Then use qBittorrent's **Add peers** on a torrent it already knows, targeting the listener address. The received handshake registers its hash and is replayed to anacrolix. Restrict the port with a firewall to the master peer as well; the CIDR allowlist is not a replacement for firewalling.

Connection lifecycle, peer IDs, reserved bits, extension-handshake capabilities, registration, and close events are logged by default. With `-wire-debug`, BITFIELD messages include the piece count, have/missing ranges, and normalized bitmap hex. If metadata has not arrived yet, the raw bitmap is logged first and the piece-aware summary is logged once metadata becomes available. Other peer-wire messages log their type and sizes without payload contents. `-debug` enables anacrolix's internal debug output, which may include torrent names or metadata-derived text.

Run checks from this directory:

```sh
go test ./...
go vet ./...
```
