# VPS-Assisted qBittorrent Relay (Master-Driven Ring-Buffered Client)

## 1. Overview
This project specifies a **master-driven, ring-buffered BitTorrent client/relay** running on a public VPS (e.g., EDIS Global in Bulgaria) connected to a home server over a WireGuard tunnel (`wg0`). The home server runs behind CGNAT (without a public IPv4) and keeps its primary qBittorrent instance routed through its regular residential ISP.

Instead of forwarding raw ports or maintaining a second full torrent client, the VPS runs a specialized BitTorrent daemon on a single public listening port (TCP + UDP/DHT/uTP) alongside a tiny WireGuard-only control endpoint for tracker synchronization. It acts as a full public BitTorrent peer—capable of both incoming and outgoing swarm connections plus HTTP/UDP tracker announces—whose **piece fetching, strictly bounded storage buffer, public upload eligibility, and rate limiters are entirely governed by whitelisted "master" peers** (e.g., `10.20.0.2`).

---

## 2. Goals & Non-Goals

### Goals
- **Last-Resort VPS Engagement:** Use the VPS only for torrents that stall at home (e.g., $\ge 1\text{ hour}$ without progress) or are explicitly tagged (`vps-relay`).
- **Full Public Reachability & Tracker Support:** Accept incoming TCP/uTP connections, participate in DHT/PeX, and announce to HTTP/UDP trackers pushed by the home controller to reach firewalled peers that the home server cannot contact directly.
- **Strictly Limited Buffer:** Enforce an absolute, non-negotiable memory/disk ceiling (`MAX_BUFFER_BYTES`) across all active torrents on the VPS.
- **Master-Controlled Lifecycle:** Download and retain pieces *only* while needed by at least one whitelisted master peer, evicting chunks deterministically once delivered and drained.
- **Independent Dual Speed Caps:** Apply separate, configurable upload/download rate limits for whitelisted master peers versus public swarm peers.
- **Zero-Clutter UX:** Control and visualize VPS usage directly inside the main home qBittorrent WebUI using a single visible tag (`vps-relay`).

### Non-Goals
- **Eliminating Double Transit:** Any piece relayed through the VPS consumes $1\times$ ingress (swarm $\to$ VPS) and $1\times$ egress (VPS $\to$ home over WireGuard), plus any capped public uploads.
- **Long-Term Seeding from the VPS:** The VPS holds no permanent files; once master peers have the pieces, the VPS buffer drains to zero and sends `event=stopped` to active trackers.
- **Dual-IP Private Tracker Spoofing (By Default):** Private torrents (`private=1`) are guarded from dual-IP passkey announces unless explicitly enabled in configuration.

---

## 3. System Architecture

```text
           [ Public BitTorrent Swarm & HTTP/UDP Trackers ]
          (Incoming & Outgoing TCP / uTP / DHT / PeX / Announce)
                                │
             Public Rate Cap (DL / UL strictly capped)
                                │
                                ▼
       ┌─────────────────────────────────────────────────┐
       │         VPS Daemon (Public IP + wg0)            │
       │  • Public BitTorrent Port: 0.0.0.0:51413        │
       │  • WG Control API: 10.20.0.1:51414 (Trackers)   │
       │  • Whitelist identifies Master IPs (10.20.0.2)  │
       │  • Hard Buffer Cap: MAX_BUFFER_BYTES            │
       │  • Chunk Ref-Counting:                          │
       │      - masters_needing (from BITFIELD / HAVE)   │
       │      - public_inflight (active block sends)     │
       └─────────────────────────────────────────────────┘
                   ▲                        ▲
    Tracker Push   │                        │  Master Rate Cap (DL / UL)
    (HTTP POST wg0)│                        │  Direct BitTorrent Peer Link
                   │                        ▼
       ┌─────────────────────────────────────────────────┐
       │         Home Server (wg0: 10.20.0.2)            │
       │  • Primary qBittorrent (bound to normal ISP)    │
       │  • Home Controller Script:                      │
       │      - Polls WebUI API (`/torrents/info`,       │
       │        `/torrents/trackers`, `/torrents/peers`) │
       │      - Pushes tracker URLs to VPS Control API   │
       │      - Manages `vps-relay` tag & `addPeers`     │
       └─────────────────────────────────────────────────┘
```

---

## 4. VPS Relay Daemon Specification

### 4.1 Single-Port Peer Classification & Control Socket
- **BitTorrent Socket (`0.0.0.0:51413` TCP/UDP):** Listens across both `eth0` (public IP) and `wg0` (WireGuard):
  - **Master Peers:** Connections originating from `MASTER_WHITELIST_IPS` (e.g., `10.20.0.2/32`). Master peers are authorized to register unknown `info_hash` sessions, drive piece prioritization, and keep pieces pinned in the buffer.
  - **Public Peers:** All other IPv4/IPv6 addresses. If a public peer initiates a handshake for an `info_hash` not currently active for any master peer, the connection is immediately dropped.
- **Tracker Control API (`10.20.0.1:51414` HTTP, `wg0` only):** Lightweight internal endpoint restricted strictly to `MASTER_WHITELIST_IPS` that accepts tracker lists pushed by the home controller script.

### 4.2 Session Activation, Metadata & Tracker Ingestion
1. **Tracker Push (Home $\to$ VPS):** Before (or immediately after) calling qBittorrent's `addPeers`, the home controller queries qBittorrent's `/api/v2/torrents/trackers?hash=<hash>` and sends an HTTP request over WireGuard:
   ```http
   POST http://10.20.0.1:51414/v1/trackers
   Content-Type: application/json

   {
     "info_hash": "a1b2c3d4e5f6...",
     "trackers": [
       "udp://tracker.opentrackr.org:1337/announce",
       "http://tracker.openbittorrent.com:80/announce"
     ]
   }
   ```
   - If the `info_hash` session is already active, trackers are dynamically injected immediately.
   - If the BitTorrent handshake has not arrived yet, the daemon caches the tracker list in memory for a short TTL (e.g., `60s`) and attaches it as soon as the master peer completes its handshake.
   - If a user triggers the VPS manually via qBittorrent's `Add peers` UI without pushing trackers first, the daemon still operates via DHT/PeX (and picks up trackers on the home controller's next polling tick if `vps-relay` is present).
2. **Handshake & Metadata (`ut_metadata`):** When the master peer connects on port `51413`, the daemon reads the `info_hash`, fetches the `info` dictionary from the master peer via **BEP 9 (`ut_metadata`)**, and parses the master peer's `BITFIELD` and `HAVE` stream.
3. **Private Torrent Safeguard (`private=1`):** Once `ut_metadata` completes, the daemon checks whether `info.private == 1`:
   - If `allow_private_trackers` is `false` (default), the daemon disables DHT/PeX *and* skips tracker announces containing personal passkeys (or refuses to relay private torrents) so the user's private tracker account never sees simultaneous dual-IP announces from two different client IDs.
   - On standard public torrents (`private != 1`), the daemon announces normally to all pushed HTTP/UDP trackers using its public VPS IP and listening port, and cleanly sends `event=stopped` upon session teardown.

### 4.3 Strictly Limited Buffer & Sliding-Window Prefetch
Total storage allocated to piece data across *all* active torrents must satisfy:
$$\text{AllocatedBytes} \le \text{MAX\_BUFFER\_BYTES}$$

- **Fixed Piece Pool / Arena:** Allocate a strict byte or block pool up front (in RAM or a fixed-size disk backing file). Never allocate beyond `MAX_BUFFER_BYTES`.
- **Admission Control (Backpressure):** Before requesting a new piece from the public swarm, the piece scheduler reserves space equal to `piece_length`. If free buffer capacity is insufficient:
  1. Attempt immediate eviction of eligible (unpinned) buffered pieces.
  2. If capacity is still full, **pause new swarm piece requests** until a master peer finishes downloading an already-buffered piece and sends `HAVE`.
- **Prioritization:** Only pieces where `masters_needing` is non-empty are marked as desired. Pieces already held by all connected masters have priority `0` (never fetched).

### 4.4 Reference-Counted Retention & Eviction Policy
Every buffered piece maintains two tracking states:
- `masters_needing`: Set of connected master peers whose `BITFIELD`/`HAVE` state indicates they do not yet possess the verified piece (subject to a `MASTER_DISCONNECT_TTL`, e.g., `180s`, so dropped tunnels cannot pin memory indefinitely).
- `public_inflight`: Count of active block requests currently being transmitted to public peers (subject to a strict `PUBLIC_SEND_TIMEOUT`, e.g., `15s`, to prevent slow-loris pinning).

**Lifecycle Transitions:**
1. **Active:** `masters_needing` is non-empty. Piece is retained in buffer; available for upload to both master peers and public peers.
2. **Draining (Gated):** All master peers send `HAVE` for the piece (`masters_needing` becomes empty). New public requests for this piece are **denied** immediately; any in-progress block transmission (`public_inflight > 0`) is allowed to finish up to `PUBLIC_SEND_TIMEOUT`.
3. **Evictable:** `masters_needing` is empty **and** `public_inflight == 0`. The piece slot is immediately reclaimed and zeroed/reused for the next missing piece.
4. **Session Teardown:** When no master peers need any remaining pieces (torrent reaches $100\%$ on master) or all masters disconnect past `MASTER_DISCONNECT_TTL`, the daemon sends `event=stopped` to active trackers, leaves the DHT/swarm for that `info_hash`, closes public connections, and releases all remaining buffer slots.

### 4.5 Public Download Gating
To participate fairly in BitTorrent tit-for-tat (improving download speeds from public peers) without turning the VPS into an open seedbox:
- **Master-Active Condition:** Public peers are only unchoked and allowed to request pieces while at least one master peer is actively connected and missing pieces on that torrent.
- **No-Master Gate:** The moment `masters_needing` is empty at the piece level (or torrent level), public peers are choked / denied new block requests. The VPS never fetches pieces solely to satisfy public peer demand.

### 4.6 Independent Dual Rate Limiters
Traffic passes through two independent token-bucket rate limiters based on peer classification:

| Traffic Class | Scope | Configurable Parameters | Purpose |
| :--- | :--- | :--- | :--- |
| **Master Cap** | Whitelisted IPs (`wg0`) | `MASTER_MAX_DL_BPS`<br>`MASTER_MAX_UL_BPS` | Prevents WireGuard tunnel saturation from starving home LAN / VPS reverse-proxy web traffic. |
| **Public Cap** | All non-whitelisted IPs | `PUBLIC_MAX_DL_BPS`<br>`PUBLIC_MAX_UL_BPS` | Protects metered monthly VPS quota (e.g., EDIS Global) while maintaining enough upload for swarm reciprocation. |

*(Note: From the VPS daemon's perspective, `MASTER_MAX_UL_BPS` caps the speed at which the home qBittorrent downloads pieces from the VPS buffer.)*

---

## 5. Home Controller & Tagging Workflow

A lightweight background script runs on the home server, polling the local qBittorrent WebUI API every `60–120` seconds.

### 5.1 Tags
- `vps-relay`: Single visible tag in qBittorrent acting as both **manual override trigger** and **active VPS indicator**.
- `vps-skip` *(optional)*: Excludes specific torrents (e.g., huge non-urgent archives or private trackers) from automatic VPS attachment.

### 5.2 Local State Tracking
Stored in a small JSON file (`state.json`) keyed by `info_hash`:
```json
{
  "a1b2c3d4...": {
    "mode": "auto",
    "stalled_since": 1766490000,
    "attached_at": 1766493600,
    "trackers_synced_at": 1766493600,
    "healthy_since": null
  }
}
```

### 5.3 Tracker Extraction Helper
Whenever attaching or refreshing an active `vps-relay` torrent:
1. Query `/api/v2/torrents/trackers?hash=<hash>`.
2. Filter out pseudo-entries (`** [DHT] **`, `** [PeX] **`, `** [LSD] **`) and keep valid `http://`, `https://`, and `udp://` announce URLs.
3. `POST` the filtered list to `http://10.20.0.1:51414/v1/trackers` (and optionally call `DELETE /v1/torrents/<hash>` on detach for instant teardown without waiting for `MASTER_DISCONNECT_TTL`).

### 5.4 Controller Decision Matrix
Evaluated per incomplete torrent on each polling cycle:

1. **Exclusion (`vps-skip` present):**
   - Ignore stall timers. If currently attached in `"auto"` mode, detach VPS peer, notify VPS control API, remove `vps-relay`, and delete state entry.
2. **Manual Trigger (`vps-relay` tag present, hash not in `state.json`):**
   - User added the tag manually (or existed prior to script startup).
   - Record `mode = "manual"`, push trackers to `10.20.0.1:51414/v1/trackers`, and call `/api/v2/torrents/addPeers` with `10.20.0.1:51413`.
   - Re-assert `addPeers` and re-sync trackers if newly added while `vps-relay` remains.
3. **Manual Removal (`vps-relay` tag absent, hash in `state.json`):**
   - User manually removed the tag to abort VPS usage.
   - Notify VPS control API (`DELETE /v1/torrents/<hash>`), disconnect peer, and delete state entry.
4. **Auto-Attach (hash not in `state.json`, no `vps-skip`):**
   - Track continuous stall duration (`state == "stalledDL"` or `dlspeed == 0` with `0` active non-VPS peers).
   - Once stalled continuously for $\ge 3600\text{ seconds}$ (1 hour), push trackers to `10.20.0.1:51414/v1/trackers`, call `addPeers` (`10.20.0.1:51413`), add tag `vps-relay`, and record `mode = "auto"`.
5. **Auto-Detach (`mode == "auto"`):**
   - Inspect `/api/v2/torrents/peers` for the torrent.
   - If non-VPS external peers connect and sustain download throughput above a minimum threshold for a hysteresis window (e.g., `10 minutes`), or the torrent reaches `100%` completion:
     - Notify VPS control API (`DELETE /v1/torrents/<hash>`), disconnect VPS peer, remove `vps-relay` tag, and clear state entry.

---

## 6. Recommended Configuration Defaults (EDIS Global Profile)

```yaml
network:
  bittorrent_listen_addr: "0.0.0.0:51413"
  control_api_listen_addr: "10.20.0.1:51414"   # Bound strictly to WireGuard wg0
  master_whitelist:
    - "10.20.0.2/32"

trackers:
  allow_private_trackers: false     # Guard against dual-IP passkey bans when private=1
  pending_cache_ttl_sec: 60         # Hold pushed trackers while awaiting BT handshake

buffer:
  max_buffer_bytes: 268435456       # Strict 256 MiB hard cap
  master_disconnect_ttl_sec: 180    # Free pinned pieces 3m after master drops
  public_send_timeout_sec: 15       # Prevent stalled public peers from pinning chunks

rate_limits:
  master_max_dl_kbps: 2048          # Metadata / rare reverse sync from master
  master_max_ul_kbps: 51200         # 50 MiB/s cap from VPS buffer -> Home qBittorrent
  public_max_dl_kbps: 25600         # 25 MiB/s cap from Public Swarm -> VPS buffer
  public_max_ul_kbps: 1024          # 1 MiB/s cap from VPS buffer -> Public Swarm

home_controller:
  qbittorrent_url: "http://127.0.0.1:8080"
  vps_peer_addr: "10.20.0.1:51413"
  vps_control_url: "http://10.20.0.1:51414"
  poll_interval_sec: 60
  stall_trigger_sec: 3600           # 1 hour stall before auto-attaching VPS
  healthy_detach_sec: 600           # 10 min healthy external peers before detaching
  tag_active: "vps-relay"
  tag_exclude: "vps-skip"
```

---

## 7. Implementation Stack & Edge-Case Mitigations

- **Recommended Daemon Stack:** Go with **`anacrolix/torrent`**. It natively supports `Torrent.AddTrackers([][]string)` on active or magnet/hash-only torrents, exposes custom `storage.ClientImpl` backends (ideal for a strict `MAX_BUFFER_BYTES` slab allocator), provides per-connection callbacks to classify master vs. public peers, and integrates cleanly with `net/http` for the `10.20.0.1:51414` control socket.
- **Instant Clean Detach Bonus:** Having the tiny `wg0` HTTP control socket (`10.20.0.1:51414`) solves a second problem for free: when the home controller decides to detach a torrent, sending `DELETE /v1/torrents/<hash>` lets the VPS drop the TCP connection to qBittorrent, send `event=stopped` to trackers, and free buffer memory *immediately*—without needing clunky temporary IP bans on qBittorrent or waiting 3 minutes for `MASTER_DISCONNECT_TTL`.
- **Oversized Piece Guard:** If a torrent uses unusually large pieces (e.g., $16\text{ MiB}$ or $32\text{ MiB}$ pieces) and multiple torrents are active simultaneously, ensure `MAX_BUFFER_BYTES` is at least $4\text{--}8\times$ the maximum allowed `piece_length`, and reject torrents whose `piece_length` exceeds a safe fraction (e.g., $25\%$) of total buffer size.
- **Deadlock Prevention:** Never allow `public_inflight` or unverified partial pieces to consume $100\%$ of `MAX_BUFFER_BYTES`. Reserve at least $1\text{--}2$ piece slots exclusively for active completion and discard partial blocks of lower-priority pieces if buffer pressure hits $100\%$.
- **AUP & Traffic Accounting:** Because every relayed byte traverses the VPS twice ($1\times$ swarm ingress + $1\times$ WireGuard egress) plus capped public uploads, keep `public_max_ul_kbps` conservative and restrict usage to legal or low-risk stalled torrents in accordance with EDIS Global's Acceptable Use Policy.