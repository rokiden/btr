# VPS-Assisted qBittorrent Relay — Current Brief

This brief captures the current design and supersedes conflicting public-upload, API, and rate-limit decisions in the longer research document.

## Purpose

A public VPS helps the home qBittorrent client acquire pieces for stalled or explicitly tagged torrents. The home server is behind CGNAT and connects to the VPS over WireGuard.

## Operation

1. The home controller registers a torrent through the WireGuard-only API **before** asking qBittorrent to connect to the VPS. Torrents are never created from an unknown handshake.
2. Only allowlisted WireGuard peers are masters. The VPS obtains metadata as needed and tracks each master’s `BITFIELD` and `HAVE` messages.
3. The VPS downloads only pieces missing from at least one active master. It stores piece data in a strictly bounded pool backed by one ephemeral disk file rather than RAM; completed pieces are evicted after all masters have them and in-flight master uploads finish.
4. Public swarm peers are **download sources only**. The VPS sends them no piece availability (`BITFIELD`/`HAVE`) and never uploads piece data to them. Masters can see and download available pieces.
5. The home controller renews an expiring lease while the torrent remains eligible for relay. If renewals stop, the VPS stops fetching, closes the session, sends tracker `stopped`, and frees remaining state when the lease expires. Once metadata is known and at least one master is connected, if every currently connected master reports every piece, the VPS immediately drops the whole session: teardown closes peer connections and storage handles, returns unpinned buffered pieces to the pool immediately, releases pinned pieces when their readers close, requests tracker `stopped`, and removes the session. The completion check applies and revalidates every already-queued availability event (including master add, claim, and close) before dropping, so a pending event cannot be missed. Zero connected masters is not completion, and a completion drop is not counted as a lease expiry. Completion teardown and `PUT` serialize on the registry mutex: a `PUT` that takes it before teardown may return `200` and then have that session dropped, while a `PUT` after teardown finds no session and creates a fresh one (`201`). The controller should stop renewals after completion.

## Piece storage

- Piece data is stored in one fixed-size backing file on ephemeral disk under the run's per-run `btr-go-peer-*` cache subdirectory, not in an in-memory slab. Cache location is the required explicit `-cache-dir` parent directory, with no `TMPDIR` reliance; relative paths are resolved to absolute paths for lifecycle safety. The relay creates the parent if absent with restrictive permissions for newly created directories, creates the per-run subdirectory (mode `0700`), and creates the file inside with mode `0600`. On shutdown it removes only the per-run child and leaves the configured parent. There are no overflow files, and cache contents are ephemeral; nothing persists across restarts.
- The full rounded capacity (`-max-buffer-bytes`, default 256 MiB, rounded down to whole 16 KiB blocks) is reserved up front using Linux `fallocate`. Normal disk I/O can still use reclaimable kernel page cache, so this avoids allocating the whole pool in the Go heap but does not eliminate RAM use. There is no sparse-truncation or zero-write fallback; startup fails clearly if the platform, filesystem, or free space cannot guarantee the reservation. The supported target remains Linux with a filesystem that supports guaranteed `fallocate` allocation, enough free space, and permissions for the backing file in addition to other temporary data.
- The hard buffer cap, 16 KiB block allocator, pinning, accounting, and zero-before-reuse semantics are unchanged. If zeroing fails partway, the piece is quarantined and its torrent session is dropped so corrupted bytes cannot be served. Buffer teardown defers unlinking the backing file and closing its descriptor while readers pin data. Process cleanup removes the per-run cache subdirectory while preserving the configured parent; any reader still holding an open descriptor remains valid until it closes.

## Control API

Bind the API to WireGuard and restrict it to the master allowlist. It must support:

- `PUT /torrents/<hash>` — idempotently register or update the torrent, including its tracker list and lease duration. Repeated successful calls renew the lease without resetting the active session. After a session ends by lease expiry or completion, a subsequent `PUT` creates a new session.

The home controller must wait for successful registration before asking qBittorrent to add the VPS peer. The API is unversioned; no `DELETE` endpoint is required.

## Metrics

Expose Prometheus metrics at `/metrics` using anacrolix's expvar metrics through a Prometheus collector. The `-metrics-listen IP:port` endpoint is configurable and defaults to `127.0.0.1:9100`; container deployments may bind a container interface or wildcard address and must restrict reachability through a private container network, host port publication, and/or firewall. Add relay-specific metrics for buffer usage, master piece demand, leases, and per-class traffic.

## anacrolix/torrent integration

Use the Go library at `../anacrolix-torrent`, based on v1.66.2. All required library changes are implemented. Configure its per-class seeding control so masters receive piece availability and uploads, while swarm peers receive neither but can still provide downloads. Set the client-wide `DropMutuallyCompletePeers=false` (it applies to all peer classes, not only masters) so the library does not drop a mutually complete master before the relay observes the final master state and tears the session down itself. No further library feature work is currently required.

Piece priorities, custom storage, and global upload/download rate limits are available in the library. Use one global peer download limit shared by swarm and master connections and one global upload limit, which applies to piece data sent to masters. Tracker/DHT traffic is outside those limits.
