# btr

A Go VPS-side relay that helps a home qBittorrent client obtain missing torrent pieces. The home controller registers each torrent, its tracker tiers, and an expiring lease through the control API **before** asking qBittorrent to connect. Incoming BitTorrent handshakes never create sessions.

The relay tracks connected masters' piece availability and downloads only pieces missing from at least one master into a strictly bounded shared buffer stored in a disk-backed file rather than RAM. Peers whose source IP is in `-allow` are masters: they receive piece availability and may download buffered pieces. Other peers are swarm sources: they may provide downloads but receive no piece availability or piece data. Once metadata is known and every connected master has every piece, the relay drops the whole session; sessions also end when their leases expire.

## Incoming peer connections

The custom TCP listener reads the standard 68-byte plaintext handshake and, for a registered hash, returns the **same buffered connection** to anacrolix. Connections that cannot be judged as plaintext are passed to anacrolix as possible MSE: a first byte other than 0x13, a 0x13 start whose protocol name does not match, or a 0x13 start that is still incomplete at the inspection deadline. These handshakes never create a session, and anacrolix refuses MSE for hashes it does not hold. The relay closes a socket without handing it on when a complete plaintext handshake names an unregistered hash, when it ends before a first byte or a complete candidate arrives, when no byte arrives before the inspection deadline, or when its pool is full at accept.

## Development setup

`go.mod` builds against the fork of `anacrolix/torrent` that provides the per-class peer APIs (`PeerClassRule`, `PeerClassPolicy`, `PeerConn.PeerClass`). Use Go 1.26.12 or newer. The fork is pinned by commit `792ec9ae15dd5aea4946fc4ed32831f64fb0da22` from `https://github.com/rokiden/anacrolix-torrent` (branch `feat/per-class-seeding`):

```text
replace github.com/anacrolix/torrent => github.com/rokiden/anacrolix-torrent v0.0.0-20261223212036-792ec9ae15dd
```

The `require` line keeps the upstream version `v1.66.2` as the fork's base version; the replace directive ignores it for building. From the repository root, run the checks:

```sh
go test ./...
go vet ./...
```

## Run

From the repository root, `go run ./cmd/btr -h` prints the flag usage and exits 0. To build a standalone binary, run `go build -o /tmp/btr ./cmd/btr`.

Configuration flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-listen` | required | BitTorrent TCP listen address as `IP:port` (IP literal; `0.0.0.0:port` for all IPv4 interfaces). A UDP socket for uTP/DHT uses the same address and port. |
| `-api-listen` | required | Control API listen address as `IP:port` (IP literal; must not be unspecified). |
| `-data-dir` | required | Existing dedicated directory used directly for the piece-buffer `cache.bin` and the torrent library's completion DB and sidecars. Must already exist and be a directory; it is never created by the relay, and no per-run or other app-created subdirectories are made. Must be on a Linux filesystem that supports `fallocate` and `flock` on the directory, with a Linux kernel that provides `statx` mount IDs (`STATX_MNT_ID` or `STATX_MNT_ID_UNIQUE`); relative paths are resolved to absolute paths. Startup acquires a nonblocking exclusive directory lock, recursively removes all existing contents, and fails if the path is missing/not a directory, cannot be locked/cleaned, or its mount boundary cannot be verified. The directory itself may be a mountpoint, but cleanup refuses to descend into any child with a different mount ID, including same-filesystem bind mounts. Files remain after shutdown and are cleaned on the next startup. |
| `-metrics-listen` | `127.0.0.1:9100` | Configurable metrics bind address as `IP:port` (IP literal; supports a container interface or wildcard address). |
| `-allow` | `127.0.0.1/32,::1/128` | Comma-separated master peer CIDRs; also the control API allowlist. At least one is required; individual `/0` and IPv4-mapped `/96` entries are rejected. |
| `-max-torrents` | `8` | Maximum active torrent sessions; at least 1. |
| `-handshake-timeout` | `5s` | Incoming handshake inspection deadline and library handshake timeout; positive. |
| `-max-buffer-bytes` | `268435456` (256 MiB) | Hard cap on the disk-backed piece buffer across all torrents, rounded down to whole 16 KiB blocks; at least one block. |
| `-global-download-bytes-per-sec` | `26214400` (25 MiB/s) | Shared peer download limit in bytes/sec; positive. |
| `-global-upload-bytes-per-sec` | `52428800` (50 MiB/s) | Shared upload limit for piece data sent to masters, in bytes/sec; positive. |
| `-debug` | `false` | Enable anacrolix debug logs. |
| `-wire-debug` | `false` | Log each peer-wire message without payload contents. |

`-listen`, `-api-listen`, and `-data-dir` have no defaults and must be given explicitly. `-listen` and `-api-listen` are `IP:port` with IP literals only. All listener ports must be integers from 1 to 65535; port 0 and hostnames are rejected. Set `-api-listen` to a specific IP assigned to the WireGuard interface; validation rejects unspecified addresses but does not verify interface membership. Use `0.0.0.0:port` on `-listen` only if all IPv4 interfaces are intended. The relay binds a UDP socket on the `-listen` address and port for uTP and DHT, so allow both TCP and UDP there. `-metrics-listen` also accepts an explicit IP literal and port, including a specific container interface or wildcard (`0.0.0.0:port` / `[::]:port`); its default remains `127.0.0.1:9100`. Hostnames are rejected, and the metrics listener remains separate from the control API and BitTorrent listeners. It has no authentication, so constrain non-loopback access with the container network, port publication, and/or firewall.

`-data-dir` is the explicit dedicated data directory and is required; relative paths are resolved to absolute paths. The directory must already exist, and startup fails if it is missing or not a directory; the relay never creates it or any child directory. Because startup recursively removes every existing entry in this directory, it must be a dedicated directory used only by this relay. The path is canonicalized (symlinks resolved) before use. Cleanup refuses, before removing anything, a data directory that is the filesystem root, the current working directory, or an ancestor of the working directory; the check compares device and inode, so symlink aliases cannot bypass it. Before cleaning, the relay acquires a nonblocking exclusive Linux `flock` on the directory itself and holds it for the process lifetime, creating no separate lock file or subdirectory; a concurrent instance using the same directory fails startup instead of deleting the running instance's files. Cleanup then runs on that same locked directory descriptor, not a path re-resolved after locking, using descriptor-relative `openat`/`statx`/`unlinkat` that never follows symbolic links (links are removed, their targets kept), so renaming or replacing the path after locking cannot redirect the removal. Cleanup records the locked directory's Linux `statx` mount ID (requesting `STATX_MNT_ID` with unique `STATX_MNT_ID_UNIQUE` where available) and requires every entry in the tree to have that same mount ID. The data directory itself may be a mountpoint, but a child on a different mount ID (including a same-filesystem bind mount) is refused rather than entered. The entire tree is preflight-scanned before deleting any entry, so an existing child on another mount fails startup without removing anything; the mount check is repeated during deletion to catch races, and any failure then stops cleanup immediately. If the kernel or filesystem cannot report a mount ID, cleanup fails closed instead of assuming a boundary is safe. Startup also fails if the directory cannot be locked or cleaned, and non-Linux builds fail startup because neither the lock nor the descriptor-relative cleanup is available. The piece-buffer backing file (`cache.bin`), the torrent library's completion DB (for example `.torrent.db` or `.torrent.bolt.db`) and its sidecars (such as SQLite `-wal`, `-shm`, or `-journal` files) live directly in this directory. On normal shutdown the files are closed but retained in place; they are removed only by the next startup's cleanup, so contents are never reused across restarts.

The directory `flock` coordinates only cooperating relay instances. Cleanup stays on the locked descriptor, but subsequent `cache.bin` and completion-DB opens use the canonical path string, so the data-directory path and its parent directories must remain stable and must not be writable by untrusted processes for the lock to protect the live files.

`-max-buffer-bytes` capacity is rounded down to a whole number of 16 KiB piece blocks; the remainder below one block is unused, and a value below one block is rejected. Piece data is stored on disk, not in an in-memory slab: the relay creates one fixed-size backing file named exactly `cache.bin` (mode `0600`) directly in `-data-dir`. Choose a disk-backed mount for `-data-dir` in containers rather than a memory-backed `tmpfs`. The full rounded capacity is reserved up front with Linux `fallocate`; there is no sparse-truncation or zero-write fallback. Startup fails clearly if the platform, filesystem, or free space cannot guarantee the reservation. This build is supported on Linux with a filesystem that supports guaranteed `fallocate` allocation and `flock` on directories, enough free space, and permissions for the backing file and the library's completion DB and sidecars directly in `-data-dir`. There are no overflow files. Failed buffer construction removes a partial `cache.bin`; normal `Close` closes the descriptor but does not unlink `cache.bin`, and released piece blocks are zeroed before reuse or close. Buffer teardown defers closing the descriptor while readers pin data; if a later startup removes the path first, a pinned reader remains valid through its open descriptor until it closes. Freed blocks are zeroed on disk before reuse, coalescing contiguous block runs; if zeroing fails partway, the piece is quarantined and the affected torrent session is dropped so corrupted bytes cannot be served. The hard `-max-buffer-bytes` cap and 16 KiB block allocator are unchanged. Normal disk I/O can still use reclaimable kernel page cache; this avoids allocating the whole pool in the Go heap, but is not a promise of zero RAM use.

`-allow` validation checks each CIDR entry: it rejects a single `/0` entry and a single IPv4-mapped `/96` entry, but does not detect a union of entries that together cover every address (for example two halves of the IPv4 space). Keep `-allow` to explicit master CIDRs.

Provision the existing dedicated data directory once; it must be writable by the relay user. For example:

```sh
install -d -m 0700 /var/lib/btr
```

For the current host-network test, the host has `10.89.0.1` on the same network as qBittorrent (`10.89.0.209`). Bind only that interface and allow qBittorrent's source IP:

```sh
./btr -listen 10.89.0.1:51413 -api-listen 10.89.0.1:51414 -data-dir /var/lib/btr -allow 10.89.0.209/32 -debug -wire-debug
```

On SIGINT, SIGTERM, or SIGHUP, the relay shuts down the metrics and control API HTTP servers, drops registered sessions (closing peer connections and storage handles; unpinned buffered pieces return to the pool immediately and pinned pieces are released when their readers close), closes the torrent client, handshake listener, and remaining listeners, closes the piece buffer and releases the data directory lock while retaining `cache.bin`, the completion DB, and the data directory itself. An in-flight reader remains valid through its open descriptor until it closes, even if a later startup has already unlinked the file. There is no `DELETE` API: to end one session without stopping the process, stop renewing its lease and let it expire.

**Peer-data rate limits.** `-global-download-bytes-per-sec` (default 25 MiB/s) caps the peer-wire bytes read from every peer connection, master and swarm alike. `-global-upload-bytes-per-sec` (default 50 MiB/s) caps piece data sent to peers, which in practice means masters, since swarm peers receive no piece data. Each is one limiter shared by all connections, not a per-class limit. Values are bytes per second and must be positive. Tracker and DHT traffic is not charged to either limit. The download burst is one second of rate, with a 1 MiB minimum, so a cold start can exceed the rate by up to one burst. The upload burst is the largest peer request the library accepts (1 MiB by default), so every accepted request fits in one reservation.

Registration is the only way to create a torrent: the control API below, through the internal registry (`torrent_registry.go`). Sessions get a fixed-capacity disk-backed piece buffer, a tracker list, `-max-torrents` enforcement, and demand-driven piece downloads; uploads are governed by the peer class policy. An incoming handshake never creates a session; a complete plaintext handshake for an unregistered hash is closed, from any source.

**Demand scheduling and piece retention.** A registered session requests only pieces that at least one currently connected master lacks, once metadata is known. With no connected masters, the relay requests no pieces and does not treat the empty master set as completion. Once metadata is known and at least one master is connected, if every currently connected master reports every piece, the relay drops the entire session immediately: it closes peer connections and storage handles, returns unpinned buffered pieces to the pool immediately, releases pinned pieces when their readers close, asks trackers to send `stopped`, and removes the session. The completion decision is serialized with the availability event queue: every master add, claim, or close already queued before the check is applied and all-masters-complete is revalidated before the target is removed, so a stale `Snapshot` cannot drop the session. This completion drop is not a lease expiry and does not increment `btr_leases_expired_total`. The client-wide `DropMutuallyCompletePeers` setting is `false`, so the library does not automatically drop mutually complete peers of any class before the relay's own teardown; this keeps masters connected so the final master report always triggers the drop (its scope is client-wide, not master-only). Completion teardown and a `PUT` serialize on the registry mutex: a `PUT` that takes the mutex before teardown may return `200` and then have that same session dropped by the teardown, while a `PUT` after teardown finds no session and creates a fresh one (`201`). The home controller should stop renewing the lease after completion. The scheduler narrows requested pieces to those whose full piece reservation fits in the remaining buffer capacity, and pauses or cancels new demand under backpressure; the fixed pool remains a hard cap with no overflow storage, backed by its single `cache.bin` file in `-data-dir`. Each completed piece stays buffered until every currently connected master has it and any in-flight master upload has drained, then its slot is returned to the pool. Disconnecting a master removes its demand; a reconnect contributes only its fresh bitfield. Incomplete partial pieces whose demand disappears are kept (with further writes blocked) because the library has no API to reset its received-chunk bookkeeping for a released partial piece; they resume if demand returns or are freed when the session is dropped. A stale partial can therefore hold its full piece reservation indefinitely while the lease is renewed, pausing demand elsewhere when the buffer is full.

**Incoming TCP handshakes.** Each TCP socket is inspected in its own goroutine. Pending TCP sockets are bounded by two pools: 4 slots for sources in `-allow` and 16 for all others. A socket that finds its pool full is closed at once, before inspection. The relay closes a socket without handing it to anacrolix in these cases, and frees its slot before the close:
- a complete plaintext handshake that names an unregistered hash;
- an end of stream or reset before a first byte, or before a complete candidate;
- no byte before the inspection deadline (`-handshake-timeout`, 5 seconds by default).

A socket occupies its slot from accept through inspection. A 0x13 start that is still incomplete at the deadline is handed to anacrolix as a possible MSE connection. Such a socket occupies its slot for the whole inspection, up to `-handshake-timeout`, and then for the hold after the handoff, so it can hold a slot for roughly twice that long. A socket handed to anacrolix, such as a non-0x13 start, keeps its slot through the handoff.

Handed-off sockets are bounded by a timer of `-handshake-timeout` plus one second. The timer starts at the handoff, so a socket cannot wait in the queue longer than that. When anacrolix takes the socket with `Accept`, the timer restarts for the same length, so the library's own handshake deadline falls inside the hold. The slot is released when the library completes the BitTorrent handshake, when the connection closes, or when the hold expires. Expiry also closes the socket.

The library's own limit is 128 pending handshakes and 8 per IP. For incoming TCP, the separate app pools keep silent public sockets from taking the master slots and keep swarm TCP handshakes from consuming the library's full pending limit. Incoming uTP goes directly to the library and does not use these app pools; unknown uTP hashes still cannot create sessions, but public uTP handshakes can consume the library's pending slots up to its limits. `-handshake-timeout` also sets the library's handshake timeout, so the two stay consistent.

### Access control and firewalling

- **Control API (`-api-listen`):** firewall this port so only the controller's WireGuard address can reach it. `-allow` is also checked in the app, but it is not a substitute for a firewall.
- **Metrics (`-metrics-listen`):** serves `/metrics` on its configured address; the default is loopback, but container deployments may need a container interface or wildcard bind. The metrics server has no authentication. Restrict reachability with container networking, host port publication, and/or firewall rules; do not expose it publicly unless intended. It remains separate from the public BitTorrent and WireGuard API listeners.
- **BitTorrent port (`-listen`):** do not restrict it to the master. Allow both TCP and UDP on this port: TCP carries incoming peer wire and UDP is the shared uTP/DHT socket on the same address and port. The brief requires public peer sources, so the port accepts public TCP and uTP peers and the relay announces registered sessions to configured trackers, DHT, and PEX. A public peer can connect manually to a registered hash, so the port's reachability is not a discovery control. Public peers remain download sources only: the peer class policy never advertises availability or uploads piece data to them.
- **Peer classes are the access control for BitTorrent.** `-allow` marks masters, which may receive piece availability and piece uploads. Every other peer is swarm (or unknown) and receives neither, whatever its source. The class policy does not restrict downloads from public sources.
- **Firewall rules** protect unrelated services on the host and limit exposure. They do not separate masters from swarm peers on the BitTorrent port.

## Container

Build from the repository root:

```sh
podman build -t localhost/btr .
# or: docker build -t btr .
```

Run with host networking, the public TCP/UDP BitTorrent port, the WireGuard API address, and `./data` mounted at `/data`:

```sh
mkdir -p ./data
docker run -d --name btr --restart unless-stopped --network host \
  -v "$(pwd)/data:/data" btr \
  -listen 0.0.0.0:51413 \
  -api-listen 10.20.0.1:51414 \
  -data-dir /data \
  -allow 10.20.0.2/32 \
  -metrics-listen 127.0.0.1:9100
```

The image is `scratch` with the static `btr` binary, CA certificates for HTTPS trackers, and a `/data` volume. All runtime settings are passed as flags to the image. The mounted data directory must exist and is dedicated because startup removes all of its contents. Host networking is the simplest way to bind the VPS WireGuard address directly; with bridge networking, publish the BitTorrent TCP/UDP ports and choose an `-api-listen` address reachable through the container network. Run the container with your chosen non-root UID/GID and make the mounted data directory writable by that user.

## Control API

The API listens on `-api-listen` only. It has one endpoint, `PUT /torrents/<hash>`, with no version prefix and no `DELETE`. There is no token: any request whose remote IP is not in `-allow` gets `403` before the path or method is checked. Firewall the API port as described under Access control.

### Request

`PUT /torrents/<hash>` with `Content-Type: application/json`. Any other media type, including a missing header, is rejected with `415`.

`<hash>` is a 40-character hex SHA-1 v1 info hash; hex case is not significant. The body is one JSON object with two required fields:

```json
{
  "trackers": [["https://tracker.example/announce"], ["udp://tracker2.example:6969"]],
  "lease_seconds": 300
}
```

- `trackers`: the complete tracker list as tiers. `[]` is an explicit empty list and removes every tracker. Each tier is a list of URLs; only `http`, `https`, and `udp` are accepted, and tracker URLs must not contain userinfo (for example, embedded username/password). Empty tiers are allowed. `null` or a missing field is rejected.
- `lease_seconds`: the lease this request grants, in seconds. It must be a positive JSON integer. `null`, a missing field, zero, a negative value, a fraction or exponent, a quoted number, or a value above `9223372036` (the largest whole number of seconds that fits Go's `time.Duration`) is rejected. Every successful request sets the lease to now plus this value, so a renewal may change the duration.
- No other fields are accepted. The body is limited to 65536 bytes, must be a single JSON object, and must not have trailing data.

### Response

Success returns the session state as this request left it. `lease_seconds` echoes the granted duration, and `lease_expires_at` is the server-clock deadline (now plus `lease_seconds`).

```json
{
  "info_hash": "0123456789abcdef0123456789abcdef01234567",
  "created": true,
  "trackers": [["https://tracker.example/announce"], ["udp://tracker2.example:6969"]],
  "lease_seconds": 300,
  "lease_expires_at": "2026-12-24T07:50:35.412137694Z"
}
```

Errors return `{"error": "<message>"}` with `Content-Type: application/json`.

| Status | Meaning |
| --- | --- |
| `201 Created` | New session registered. `created` is `true`. |
| `200 OK` | Existing session updated and/or lease renewed. `created` is `false`. |
| `400 Bad Request` | Invalid hash; malformed, unknown-field, trailing-data, or missing-field body; invalid `lease_seconds`; invalid tracker URL. |
| `403 Forbidden` | Source IP is not in `-allow`. Checked before the path, method, or body. |
| `404 Not Found` | Path is not `/torrents/<hash>`. |
| `405 Method Not Allowed` | Method other than `PUT`; the response has `Allow: PUT`. |
| `413 Request Entity Too Large` | Body exceeds 65536 bytes. |
| `415 Unsupported Media Type` | `Content-Type` is missing or is not `application/json` (parameters such as `charset` are allowed). |
| `503 Service Unavailable` | `-max-torrents` active sessions already exist for a new hash, or the server is shutting down. Updates to existing sessions still succeed at the limit. |
| `500 Internal Server Error` | Unexpected registration failure. |

A rejected request changes nothing: it creates no session, does not change trackers, and does not renew the lease.

### Idempotency and renewal

- A repeated `PUT` with the same or a different body is safe. It returns `200`, keeps the session, its torrent, its buffered pieces, and its peer connections, replaces the tracker list, and sets the lease to now plus the request's `lease_seconds`.
- Renew by repeating the `PUT` before `lease_expires_at`. Schedule renewals from that deadline with margin, because it is the VPS clock.
- Concurrent `PUT`s for the same hash are serialized: exactly one creates the session (`201`) and the others update it (`200`). Each response reports the state its own request produced.
- Completion: once metadata is known and at least one master is connected, if every currently connected master reports every piece, the session is dropped immediately. Completion teardown and a `PUT` serialize on the registry mutex: a `PUT` that takes the mutex before teardown may return `200` and then be dropped by the teardown, while a `PUT` after teardown finds no session and creates a fresh session (`201`). The controller should stop renewals after completion. The completion drop is not counted as a lease expiry.
- Lease expiry: a session expires when the clock reaches `lease_expires_at`. A `PUT` that arrives strictly before the deadline renews the session. A `PUT` at or after it finds the session expired and creates a new one (`201`). Expiry teardown closes the torrent's peer connections and storage handle; unpinned pieces return to the pool immediately, pinned pieces are released when their readers close (for example, when an in-flight upload ends), and the torrent library is asked to send each tracker a `stopped` announce.
  - The `stopped` announce is best-effort, not guaranteed. The library sends it asynchronously after the drop, and only if an announce to that tracker succeeded earlier and the most recent announce did not fail. The stop request itself may fail, and it is lost if the process exits first.
  - A new session for the same hash can race it. The library keys announce state by info hash and tracker URL, not by info hash alone, so a `PUT` right after expiry or completion may take over the pending `stopped` for the new session's announces, and the tracker may then see no `stopped` for the old session.
  - Tracker URLs from each successful `PUT` are applied to the session. A tracker removed by a replacement `PUT` receives a best-effort `stopped`, and a dropped, completed, or expired session stops its active trackers. Public discovery (trackers, DHT, and PEX) is used only to find download sources; it does not grant swarm peers availability or piece uploads.
- Stopping a relay is done by stopping renewals; there is no `DELETE`. The session ends at its deadline or earlier if it completes.

### Controller ordering (required)

**The home controller must wait for a `2xx` response from this `PUT` before asking qBittorrent to `addPeers` for the VPS.** Call `addPeers` only after `201` or `200`. On any other status, a timeout, or a connection error, do not call `addPeers`; retry the `PUT` instead. Until registration succeeds, the VPS rejects the connection for that hash.

### Examples

```sh
H=0123456789abcdef0123456789abcdef01234567
curl -sS -i -X PUT -H 'Content-Type: application/json' \
  --data '{"trackers":[["https://tracker.example/announce"]],"lease_seconds":300}' \
  http://10.89.0.1:51414/torrents/$H

# Retry or renewal: the same request again returns 200 and renews the lease.
curl -sS -X PUT -H 'Content-Type: application/json' \
  --data '{"trackers":[["https://tracker.example/announce"]],"lease_seconds":300}' \
  http://10.89.0.1:51414/torrents/$H
```

## Metrics

`GET /metrics` is served on the configurable `-metrics-listen IP:port` address in Prometheus text format. It defaults to `127.0.0.1:9100`; for a bridge-networked container, bind to the container interface or `0.0.0.0:9100` and restrict the published host port/network to the scraper. Example local scrape when the endpoint is available on the host loopback:

```sh
curl -sS http://127.0.0.1:9100/metrics
```

For a bridge-networked container scraped from the VPS host, run the app with `-metrics-listen 0.0.0.0:9100` and publish the container port only on host loopback (for example, `127.0.0.1:9100:9100`). If Prometheus runs in another container, attach both containers to a private network and scrape the relay's container address. Do not publish the endpoint on a public interface unless that exposure is intentional.

The endpoint exports anacrolix's expvar metrics through a Prometheus collector under `go_expvar` (for example `go_expvar{key0="torrent",...}`). The top-level `memstats` expvar is intentionally omitted, like missinggo's collector. Unbounded peer-controlled dynamic keys are filtered before value serialization or traversal: the `mseCryptoProvides` map and the `torrent` map's `Extended messages written for protocol ...` keys. Those keys are created from remote peer input and retained permanently by the fork's expvar maps, so exporting them would make Prometheus label cardinality unbounded. Other anacrolix expvars remain exported, including `torrent` counters whose peer-derived components are bounded (for example holepunch message type, address family, and direction) and the fork's bounded maps. The relay adds these metrics:

| Metric | Type | Meaning |
| --- | --- | --- |
| `btr_buffer_used_bytes` | gauge | Piece buffer bytes charged to admitted pieces. |
| `btr_buffer_capacity_bytes` | gauge | Fixed piece buffer capacity. |
| `btr_buffer_reserved_bytes` | gauge | Bytes charged to incomplete admitted pieces. |
| `btr_buffer_pinned_bytes` | gauge | Bytes held by active piece readers (in-flight uploads). |
| `btr_buffer_free_bytes` | gauge | Uncharged bytes in the pool. |
| `btr_buffer_pieces` | gauge | Admitted pieces. |
| `btr_buffer_open_torrents` | gauge | Open buffer storage handles (active sessions). |
| `btr_master_piece_demand_pieces` | gauge | Pieces missing from at least one connected master. |
| `btr_active_leases` | gauge | Active registered sessions (not expired and not completed). |
| `btr_leases_expired_total` | counter | Sessions whose leases expired; completion drops are not counted. |
| `btr_peer_traffic_bytes_total` | counter | Peer-wire bytes, labelled by `class` (`master`, `swarm`, `unknown`) and `direction` (`received`, `sent`). |
| `btr_public_upload_requests_total` | counter | Piece upload `Request` messages observed from public peer classes (`swarm`, `unknown`) before protocol validation. Production policy denies uploads to these classes; this is an attempt counter, not a count of confirmed policy-generated rejects. |

Metric labels are bounded to the fixed `class` and `direction` values above; peer IP addresses and info hashes are never used as labels. Buffer, demand, and active-lease gauges return to their zero/baseline values when sessions are dropped or expire. If an in-flight reader still pins buffered data after its session is dropped or expires, `btr_buffer_used_bytes`, `btr_buffer_pinned_bytes`, and the admitted-piece count remain above baseline until the reader closes; `btr_buffer_free_bytes` stays below capacity. `btr_buffer_reserved_bytes` remains charged only when the pinned piece is incomplete. These occupancy gauges return to baseline once the reader releases the piece. Per-class traffic and public-upload-request counters are cumulative process lifetime counters and do not decrease on cleanup. Library traffic is sampled from peer connection stats on scrape and once more asynchronously when a connection closes, so a connection that ends between scrapes still contributes its final bytes.

Connection lifecycle, peer IDs, reserved bits, extension-handshake capabilities, registration, and close events are logged by default. With `-wire-debug`, BITFIELD messages log the decoded wire bits: their count, set-bit count, set ranges, and bitmap hex. The piece count is not logged, because a callback cannot read it, and bits past the piece count are spare. Other peer-wire messages log their type and sizes without payload contents. `-debug` enables anacrolix's internal debug output, which may include torrent names or metadata-derived text.

Run checks from the repository root:

```sh
go test ./...
go test -race ./...
go vet ./...
```
