# VPS Relay Application Implementation Plan

## Scope and authority

Implement the **VPS-side Go relay application** in `go/` according to `vps_assisted_qbittorrent_relay_brief.md`. That brief is authoritative over conflicting details in the older research document. The home-side controller is not present in this repository; this plan implements and tests its API contract, not the controller itself. The required per-class library features are already implemented in `../anacrolix-torrent` and are to be integrated, not reimplemented.

## Required workflow for every step

1. Work on exactly one numbered step at a time. Use one `coder` agent to implement the step and run its tests.
2. Use a **different `coder` agent** for an independent, read-only review of the diff, tests, and step acceptance criteria. The reviewer reports findings; it does not edit files.
3. If changes are needed, return them to the implementation agent and repeat review until there are no blocking findings.
4. Append implementation, test, and review notes to `IMPL.md`. Do not change this plan after Step 1 starts.
5. Stage and commit only files belonging to the current step after review passes. Do not include unrelated pre-existing staged changes. Agents must not commit. **Do not begin the next step until the current step's commit succeeds.** User review is skipped unless a user decision is needed.

If a material requirement is discovered to be missing or contradictory, stop and ask the user before changing scope. Record the discovery in `IMPL.md`; do not change `PLAN.md` after Step 1 starts.

## Steps

### 1. Wire the Go app to the modified library

- Make `go/` build against the local `../anacrolix-torrent` fork, including a reproducible documented development setup; do not silently use the upstream module without the per-class APIs.
- Keep the existing prototype behavior otherwise unchanged in this step.
- **Test:** `cd go && go test ./...`, `go vet ./...`; add a small compile/use test for the fork's peer-class APIs.
- **Accept when:** the app demonstrably builds against the fork and all existing tests pass.

### 2. Establish app configuration and process lifecycle

- Refactor configuration into a testable structure with validated listen/API/metrics addresses, master allowlist, active-torrent limit, buffer capacity, lease duration, and global peer upload/download limits.
- Keep control API binding on the configured WireGuard interface; bind metrics to localhost. Ensure signal shutdown closes HTTP servers, the torrent client, listeners, and storage cleanly.
- **Test:** valid/default and invalid configuration cases; shutdown cleanup; `go test ./...` and `go vet ./...`.
- **Accept when:** configuration failures are explicit and resource cleanup is deterministic.

### 3. Implement strictly bounded piece storage

- Add the app's fixed-capacity piece buffer/storage adapter. Track occupied/reserved bytes and support piece reads/writes, release, and slot reuse without exceeding `MAX_BUFFER_BYTES`.
- Make capacity pressure visible to the scheduler; never allocate extra piece storage as an overflow fallback.
- **Test:** exact-capacity admission, over-cap rejection/backpressure, partial-write cleanup, concurrent reads/releases, slot reuse, and no stale data after reuse.
- **Accept when:** tests establish a hard bound and storage behavior is safe under concurrent access.

### 4. Add a torrent session registry

- Create/lookup/drop metadata-less sessions by validated v1 info hash; attach the bounded storage and configured trackers. Enforce the active-session limit.
- Registration is the only way to create sessions. A peer handshake must never create a torrent.
- Define idempotent tracker-list replacement for an existing session without resetting its storage or connections.
- **Test:** add, lookup, repeated registration, tracker replacement, capacity limit, and drop.
- **Accept when:** session state is independent of the current listener and cannot be created by an incoming peer.

### 5. Implement the control API upsert

- Add the unversioned `PUT /torrents/<hash>` endpoint with the complete tracker list and lease duration. Restrict it to the master allowlist and the WireGuard-bound API listener.
- A successful request registers/updates the session and grants or renews its lease. Repeating the request must be idempotent and must not reset an active session.
- Document that the controller must wait for success before calling qBittorrent `addPeers`. Do not add a `DELETE` endpoint.
- **Test:** valid create/update, retries, invalid hash/tracker/lease, unauthorized source, malformed request, active limit, and HTTP response behavior. Verify unknown peer handshakes still do not register hashes.
- **Accept when:** the API matches the brief and registration success is a prerequisite for connecting the master.

### 6. Add lease expiry and session teardown

- Renew lease deadlines through the upsert. On expiry, stop piece requests, drop the torrent, stop tracker announces, close peer connections, and return its storage to the pool.
- Make expiry safe under renewal/expiration races and independent of a best-effort network detach request; there is no delete route.
- **Test:** deterministic clock/timer tests for renewal, expiry, race at the deadline, tracker stop, connection teardown, and storage release.
- **Accept when:** missed renewals always bound stale session and buffer lifetime.

### 7. Classify peers and enforce per-class seeding policy

- Replace the prototype's allowlist-only listener behavior with the fork's peer-class rules: allowlisted home peers are masters; other swarm peers are swarm class. Keep API allowlisting separate from peer classification.
- Configure masters to receive piece availability and piece uploads. Configure swarm peers to receive neither, while still allowing them to provide downloads. Remove handshake-driven torrent registration.
- **Test:** class assignment for allowed and public addresses; initial availability and later `HAVE` suppression for swarm; master availability/upload behavior; denied swarm request never receives piece payload; unknown hash is not created.
- **Accept when:** public peers cannot learn about or fetch buffered pieces, but class policy does not disable downloading from them.

### 8. Enable public discovery, trackers, and metadata exchange

- Configure the torrent client for the required TCP/uTP peer connectivity and public-source discovery. Apply tracker URLs from the control API and obtain torrent metadata from connected peers as needed.
- Keep the public side a source only; tracker/DHT/PEX activity must not enable piece uploads to swarm peers. Respect the session lifecycle when trackers are replaced or a torrent is dropped.
- **Test:** deterministic local peer/metadata exchange and tracker setup/update; verify source discovery works without external Internet dependencies.
- **Accept when:** a registered session can obtain metadata and discover/download sources from its configured public sources.

### 9. Apply global peer-data rate limits

- Wire one global download limiter and one global upload limiter into the library client. Do not add per-class rate limits. The download cap is shared by master and swarm peer connections; public piece uploads remain disabled, so piece uploads are to masters.
- **Test:** config validation and limiter wiring, plus a bounded-tolerance transfer test proving the global cap is shared rather than multiplied per peer. Confirm tracker/DHT traffic is outside the configured peer-data limits.
- **Accept when:** all peer connections consume the same configured global limits.

### 10. Track master piece availability

- Capture master `BITFIELD`, `HAVE`, `HAVE_ALL`, and `HAVE_NONE` state and peer disconnects. Copy callback data into an app-owned queue; do not call client/torrent methods from callbacks that may run under library locks.
- Maintain a correct per-connected-master availability view after metadata is available, including messages received before metadata. A reconnect starts with fresh availability state.
- **Test:** bitfield parsing, updates, duplicate messages, pre-metadata messages, disconnect cleanup, and concurrent callback delivery.
- **Accept when:** app state accurately represents which active masters have each piece.

### 11. Schedule demand and reclaim delivered pieces

- Request only pieces missing from at least one connected master; update priorities as master availability changes. Pause/adapt requests when the bounded buffer has no capacity. With no connected masters, do not fetch.
- Retain each completed piece until every connected master has it and in-flight master uploads have drained, then release its slot. A partial piece whose demand disappears is marked unneeded and its future writes are blocked, but its reservation remains until demand returns or the torrent session is dropped: the current library cannot safely reset its received-chunk bookkeeping. A disconnected master stops contributing demand; on reconnect, its current bitfield determines demand again. With no connected masters, do not fetch or treat the empty master set as completed. After at least one master has connected, immediately retire completed buffered pieces once all currently connected masters have all pieces.
- **Test:** union-of-masters demand, priority changes, capacity backpressure, no-master waiting, disconnect/reconnect, in-flight upload protection, eviction, and completion cleanup.
- **Accept when:** the relay neither fetches solely for public demand nor frees data before connected masters' delivery completes.

### 12. Expose localhost Prometheus metrics

- Add `/metrics` on a localhost-only listener using anacrolix expvar metrics through a Prometheus collector.
- Export relay metrics for buffer use/capacity, master piece demand, active/expired leases, per-class peer traffic, and denied public uploads. Bound metric labels; do not use peer IPs or info hashes as unbounded labels.
- **Test:** handler output includes library and relay metrics; listener binding cannot expose the endpoint on non-loopback interfaces; counters/gauges update and return to baseline on cleanup.
- **Accept when:** local scraping works and metrics do not leak through the public BitTorrent or WireGuard listeners.

### 13. Add end-to-end relay integration tests

- Add in-process integration coverage for API registration before master connection, a public source providing a missing piece, delivery to the master, swarm upload suppression, buffer release, and lease-expiry cleanup.
- Keep the test deterministic and independent of public trackers or Internet peers.
- **Test:** run the end-to-end scenario repeatedly and with the race detector where supported.
- **Accept when:** the complete relay flow and its safety properties are proven by the integration test.

### 14. Document operation and run final checks

- Update `go/README.md` with configuration, API request example, local metrics scraping, launch/shutdown, and test commands. Keep examples consistent with the brief.
- **Test:** `cd go && go test ./...`, `go test -race ./...` where supported, `go vet ./...`, and the documented run/help path.
- **Accept when:** a developer can build, configure, run, and test the app by following the README and all checks pass.
