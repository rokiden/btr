# Implementation Notes

Implementation is in progress. Append notes here as each `PLAN.md` step is implemented, independently reviewed, and committed. The user instructed us to skip user review and commit after each step; this supersedes the earlier review gate. Do not edit `PLAN.md` after Step 1 starts.

## Baseline

- Scope: VPS-side Go application in `go/`; the home controller is outside this repository.
- `go/main.go` is currently a hash-on-handshake prototype. It creates torrents from incoming plaintext handshakes, disables upload/download and public discovery, and does not implement the current brief's API, lease, storage, class, scheduler, or metrics behavior.
- The local `../anacrolix-torrent` fork is on `doc/per-class-seeding-plan` and was reported clean, with per-class controls implemented. `go/go.mod` currently uses upstream v1.66.2 and does not yet select that fork.
- Baseline test: `cd go && go test ./...` passed. Run Go commands from `go/`; the repository root is not a Go module.
- Existing Git worktree has pre-existing staged/unstaged/untracked project changes. Do not reset or discard them or include unrelated staged files in step commits. Current `go/` staged prototype files predate Step 1.

## Step Log

For each step, append:

- Step number and summary
- Implementer and reviewer agent identifiers
- Files changed
- Tests/commands and results
- Review findings and their resolution
- User review outcome and commit hash, once committed

## Step 1 — Wire Go app to local modified library

- Implementer: `coder` agent `01a2a4d6-9c69-7128-8610-f1fe60d0c348`.
- Reviewer: independent `coder` agent session `01a2a4d8-5929-7128-8610-f20199950d81` (different from implementer; reviewer re-used its session for follow-up).
- Changes: `go/go.mod` now replaces the upstream module with `../../anacrolix-torrent` and records expected fork commit `792ec9ae15dd5aea4946fc4ed32831f64fb0da22`; `go/go.sum` was tidied; `go/peer_class_test.go` verifies fork peer-class APIs/config validation; `go/README.md` documents the exact fork revision and Go requirement.
- The current `go/main.go`, `go/main_test.go`, and `go/run.sh` were not changed during Step 1, but must be committed from the worktree along with the module changes. `HEAD` contains no Go app, and the index contains older handshake-inspector files; committing only the dependency/test changes would leave an unbuildable tree. This commit therefore includes the pre-existing hash-handshake prototype as the app baseline. Unrelated paths outside `go/` remain untouched.
- Replaced staged inspector blob IDs, retained here for recovery: `go/README.md` `83717a9e7139dc501609927a1b2e6026e883baf6`; `go/go.mod` `a93d7600760d97e133666ca60c75ec53a9a1c4a6`; `go/main.go` `cbaedacd9762b9cfc4c8ded2d3110664d3027271`; `go/main_test.go` `f48e28980c632ef3f45bc8ec489103f9363353f7`; `go/run.sh` `9e27688b90ec13291eb3eb6df30c7b7eb9bc2b7b`.
- Tests passed from `go/`: `go test -count=1 ./...`, `go vet ./...`, `go mod tidy -diff`, `go mod verify`. `go list -m -json github.com/anacrolix/torrent` resolves the replacement to `/wd/DenWorkspace/anacrolix-torrent`. The README's revision check and test commands also passed.
- Review: initial commit-tree simulation failed because the index held old inspector files; resolved by committing current worktree versions of all `go/` files. Reviewer also requested exact fork revision and Go version in setup docs; added both and chained verification/test commands. Reviewer approved the intended tree; no blocking findings remain.
- The fork contains changes beyond upstream v1.66.2 (current expected checkout is `v1.66.2-9`); integration is intentionally against that modified revision.
- User review: skipped per the user's explicit instruction. Implementation commit: `c73648d` (`build(go): wire prototype to local anacrolix fork`).

## Step 2 — Configuration and process lifecycle

- Implementer: `coder` agent `01a2a4e2-fa88-7128-8610-f2020fe38ef1`, with follow-up fixes by `coder` agent `01a2a6c3-f086-7128-8610-f208daf5d9ed`.
- Reviewer: independent `coder` agent session `01a2a6c7-22b9-7128-8610-f20a89421934`; final review approved with no blockers.
- User decisions applied at Step 2: `-listen` and `-api-listen` are required explicit IP:port values. API bind must be set to the host's WireGuard IP; code rejects unspecified addresses but does not introspect interface membership. Explicit `0.0.0.0:port` is allowed for the BitTorrent listener. Metrics remain loopback-only by config. Lease duration is supplied per request as decided in Step 5; there is no server-side lease setting.
- Defaults: 256 MiB buffer, 8 active torrents, 25 MiB/s global download, 50 MiB/s global upload, 5-second handshake timeout, and metrics `127.0.0.1:9100`. Rate limits, API, and metrics endpoint remain configuration-only until their later plan steps.
- Changes: added `go/config.go`, `go/app.go`, `go/lifecycle.go` and their unit tests; refactored `go/main.go` to parse/validate config and run with signal-aware cleanup; added a temp-build/forwarding wrapper in `go/run.sh` and `go/run_script_test.go`; updated `go/README.md` for required bind flags and wrapper cleanup. Validation rejects malformed/empty addresses, ports outside 1–65535, unspecified API addresses, non-loopback metrics, exact endpoint duplicates, empty/match-all master CIDRs, and non-positive limits/timeouts. It rejects IPv4-mapped `::ffff:0:0/96` catch-all CIDRs; combined ranges that together cover all IPv4 are not detected.
- Lifecycle closes client, listener, and storage in reverse acquisition order; concurrent `Close` calls are serialized. The shared lifecycle helper can gracefully shut down HTTP servers when Steps 5 and 12 add them. SIGHUP, SIGINT, and SIGTERM trigger graceful app shutdown and the wrapper forwards those signals.
- Tests passed from `go/`: `shellcheck run.sh`, `bash -n run.sh`, `gofmt -l .`, `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`, and `go test -count=2 -run RunScript ./...`. Tests check config defaults/invalid values, validation, lifecycle order/idempotence/concurrency, startup failure cleanup, wrapper signal forwarding/exit codes, and temporary directory cleanup.
- Review findings fixed: wrapper no longer leaves the relay running after SIGINT/TERM/HUP; signal test failures cannot orphan processes; tests assert build and storage temp dirs are removed; the IPv4-mapped all-IPv4 allowlist bypass is rejected; README describes explicit addresses and notes the metrics endpoint is added later. Nonblocking residuals: strict IP-literal validation rejects hostnames and port 0; match-all detection does not detect unions of multiple CIDRs; the API IP is not verified against a named WireGuard interface; wrapper cannot trap signals ignored at process start.
- User review: skipped per explicit instruction. Implementation commit: `f87917a` (`feat(go): add configuration and graceful lifecycle`).

## Step 3 — Strictly bounded piece storage

- Implementer: `coder` agent `01a2a6e4-5629-7128-8610-f20d8a4aa7b4`.
- Reviewer: independent `coder` agent session `01a2a6ea-760a-7128-8610-f20f9da79304`; final review approved with no blockers.
- Changes: `go/piece_buffer.go` adds an in-memory fixed slab implementing the fork storage interfaces; `go/piece_buffer_test.go` covers capacity, partial reservation/release, zeroing/reuse, pinned readers, closed handles, multi-torrent isolation, and concurrency. `go/config.go` and `go/config_test.go` now reject buffer limits below one 16 KiB block.
- Pool behavior: capacity rounds down to whole 16 KiB blocks, never up. Each piece reserves all required blocks on first write, including partial pieces. Over-cap writes return `errBufferFull` without partial admission; freed blocks are zeroed. Reads pin data against release/reuse. `Stats()` exposes capacity, used/reserved/pinned/free bytes, piece count, and open-handle count.
- Integration constraints for future steps: keep a `*bufferTorrent` handle in the session registry to call `ReleasePiece`; `OpenTorrent` alone exposes only `storage.TorrentImpl`. Before enabling data downloads, install a non-disabling storage-write error handler and make scheduler/request-window decisions account for free capacity; current `Capacity` reports total pool capacity and may not prevent write overflow. A piece larger than the pool must be rejected when metadata reveals its piece length. Step 8 must keep piece downloads disabled until Step 11's demand scheduler/backpressure is ready.
- Other behavior to handle later: `ReleasePiece` returns `errPieceInUse` for pinned pieces (retry after upload drains); `MarkNotComplete` can clear a pinned piece's completed state, so scheduler must avoid re-requesting it until pins clear. There is no per-torrent quota; first-come admission can let one torrent use the pool. Revisit fairness before Step 11 if desired. Pool memory is eagerly allocated at configured size; process RSS also includes non-pool protocol/upload buffers.
- Tests passed from `go/`: `gofmt -l .`, `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`; focused concurrency tests also passed repeated runs. Reviewer independently ran race tests and confirmed the 16 KiB validation boundary.
- User review: skipped per explicit instruction. Implementation commit: `937b9db` (`feat(go): add fixed-capacity piece storage`).

## Step 4 — Torrent session registry

- Implementer: `coder` agent `01a2a6f0-ce22-7128-8610-f2103ab1e0b8`.
- Reviewer: a different read-only `coder` agent session `01a2a6f6-9534-7128-8610-f213afe000ef`; initial review found a zero-hash panic, the implementer fixed it, and re-review approved with no remaining blockers.
- Changes: `go/torrent_registry.go` adds validated v1-hash parsing, a registry with active-session limit, metadata-less session creation, complete tracker-list replacement, lookup/drop/close, and asynchronous piece-length enforcement when metadata arrives. Each session retains its `*bufferTorrent` handle. `sessionStorage` attaches the handle to anacrolix. `go/main.go` now gates plaintext handshakes on prior registration; no handshake creates a torrent. `go/app.go` owns and closes the buffer/registry in lifecycle order. Tests cover registry behavior, tracker replacement, capacity, drop/pinned storage, handshake registration gate, oversized metadata, and shutdown. README handshake description was updated.
- Safety fix from review: `Register` rejects an all-zero hash before acquiring a buffer handle or calling fork `AddTorrentOpt` (which panics for that input); regression test asserts no panic and no leaked torrent/session/storage.
- Tracker policy: accept only `http`, `https`, and `udp`; reject `ws`/`wss` because WebTorrent is disabled in this client. The tracker list is stored/replaced now, but actual announcing remains disabled until Step 8.
- Oversized torrent handling: keep post-metadata rejection/drop. It is safe while `DisallowDataDownload` remains set; Step 8 must keep piece data downloading disabled until the piece-size check is synchronous/complete, and Step 11 must install scheduler/backpressure before enabling downloads.
- Deferred integration constraints from review: with a full pool, failed writes are immediately retried and can spin; Step 11 needs real backpressure/backoff and a non-disabling handler. Tracker `stopped` behavior cannot be exercised in production until Step 8 enables trackers. The synchronous handshake read can let one slow allowlisted peer stall accepts for `HandshakeTimeout`; pre-existing and not required for this step. No TTL/expiry until Step 6.
- Decision review: no user decision is needed. A too-large piece cannot fit under the hard cap, so reject/drop after metadata reveals its size; keep only tracker schemes supported by the configured non-WebTorrent client.
- Tests passed from `go/`: `gofmt -l .`, `go test -count=1 ./...`, `go vet ./...`, and `go test -race -count=1 ./...`. Reviewer also ran repeated race tests and scratch probes for concurrent duplicate/cap-limited registration, register/update/drop churn, metadata/drop races, and re-registration after drop.
- User review: skipped per explicit instruction. Implementation commit: `dc34bac` (`feat(go): add torrent session registry`).

## Step 5 — Control API upsert

- Implementer: `coder` agent `01a2a6fd-58bf-7128-8610-f2192c34fb62`.
- Reviewer: a different read-only `coder` agent session `01a2a725-1e97-7128-8610-f21d8dc1d2d7`; review passed with no blockers after the user's lease-policy decision.
- User decision: lease duration is supplied by each PUT request; remove related server-side configuration. The request requires positive integer `lease_seconds`. This supersedes `PLAN.md` Step 2's lease-config item; the plan remains unchanged/frozen. There is no policy maximum; the wire value is limited only to the largest whole-second duration representable by Go (`9223372036`, about 292 years), so an allowlisted controller can accidentally request a very long lease. `lease_expires_at` is returned in the response. A later shorter request can shorten the deadline.
- Changes: `go/control_api.go` implements `PUT /torrents/<hash>`; `go/control_api_test.go` covers handler and socket-level behavior. The API binds to configured `ControlAPIListenAddr`, checks source IP against `MasterAllowlist` before path/method parsing, requires JSON content type, bounds body size, rejects malformed/unknown/trailing JSON and invalid hashes/trackers/leases, and returns JSON status responses. 201 creates, 200 updates, 400 validates, 403 denies non-masters, 404/405 route/method errors, 413 oversized body, 415 wrong content type, 503 active limit/shutdown, 500 unexpected failure. No DELETE route.
- Registry `Register` now accepts per-request lease duration, renews deadline with the supplied duration, and captures created flag, tracker list, duration, and deadline under one lock for consistent concurrent responses. A 16-way same-hash test proves exactly one 201 and response state belongs to each request. The session itself remains idempotent and preserves its torrent/storage/connections while tracker list is replaced.
- Removed `LeaseDuration`, its default, validation, tests, and `-lease-duration` flag from `go/config.go` and related README. README documents JSON schema, status codes, clock skew margin, renewals, and controller ordering: wait for successful PUT before qBittorrent `addPeers`.
- Tests passed from `go/`: `gofmt -l .`, `go test -count=1 ./...`, `go vet ./...`, and `go test -race -count=1 ./...`; focused socket/concurrency tests also passed repeated race runs. Reviewer checked live listener behavior, status responses, body limits, and shutdown.
- Deferred behavior: leases are recorded but not enforced until Step 6. A PUT can succeed before metadata arrives, then the session may be dropped asynchronously if its piece size exceeds the pool; address this before downloads are enabled in Step 8. The API listener is bound to the configured IP but Step 2 validation does not verify that it is actually on WireGuard; local firewalling is still recommended. Non-allowlisted clients must send enough HTTP headers to reach the handler, bounded by server timeouts.
- User review: per-request lease decision supplied and applied; implementation commit: `ae0a379` (`feat(go): add control API upsert`).

## Step 6 — Lease expiry and teardown

- Implementer: `coder` agent `01a2a728-c912-7128-8610-f21e6f821cce`.
- Reviewer: a different read-only `coder` agent session `01a2a73c-8216-7128-8610-f2205a921f5d`; review passed with no blockers, and a final read-only check confirmed the follow-up test/docs fixes.
- Changes: `go/lease.go` introduces an injectable clock/timer interface; `go/torrent_registry.go` now owns one timer armed for the earliest active deadline, expires due sessions lazily on registry access as well as by timer, and serializes renewal/expiry under its mutex. No registry scheduler goroutine is needed. Expiry at `now >= deadline` removes the session; a PUT strictly before deadline renews the same session, while a PUT at/after deadline creates a fresh session (201).
- Teardown uses the existing `removeLocked`/`torrent.Drop` path: remove from client, stop piece requests, close peer connections, close storage, return unpinned pieces, and leave pinned storage until its reader closes. When trackers are enabled, library drop asks its announce dispatcher to send `stopped` asynchronously if an earlier announce to that info-hash/tracker URL succeeded and the most recent announce did not fail. The stop request is best-effort.
- User decision: accept tracker `stopped` as best-effort. The library can race an immediate same-hash re-registration and the tracker may not receive the old session's `stopped`; this is documented in README and accepted. Exact-deadline behavior remains strict expiry, per the plan and tests. No server-side lease cap was added; only positive whole seconds representable by `time.Duration` are accepted.
- Test-only teardown configs enable trackers and loopback TCP to verify `started`→`stopped` and remote peer connection closure. Production still has `DisableTrackers` and `DisableTCP` set until Step 8. `TestRealClockExpiresSessionWithoutTestClock` waits directly on `Torrent.Closed()` (not a registry lookup), proving the real timer fires without lazy expiry masking it.
- Tests passed from `go/`: `gofmt -l .`, `go test -count=1 ./...`, `go vet ./...`, `go test -race -count=1 ./...`; focused lease/teardown/tracker tests passed repeated race runs, including `-cpu 1,4`. Mutation probes confirmed tests fail if timer arming/expiry, `torrent.Drop`, or exact-deadline checks are removed.
- Review residuals accepted or tracked: tracker `stopped` may be lost on immediate same-hash re-registration (user accepted best-effort); one timer re-arm scans active sessions O(n), bounded by `-max-torrents`; an upload's short-lived reader pin delays freeing that piece until its read closes. The production config cannot verify API bind address is actually a WireGuard interface (pre-existing Step 2 limitation).
- User review: best-effort tracker behavior decision supplied and applied; implementation commit: `78d042f` (`feat(go): enforce session lease expiry`).
