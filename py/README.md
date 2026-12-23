# Idle libtorrent peer + uv

A minimal idle libtorrent listener for testing a peer connection/handshake. It registers one v1 torrent info hash, disables peer discovery, and does not request torrent pieces.

## Requirements

- `uv`
- CPython 3.10–3.13
- A platform supported by the `libtorrent` PyPI wheel

## Run

```sh
uv sync
uv run main.py <40-character-v1-info-hash> --listen-address 0.0.0.0 --port 6881
```

Then use your main qBittorrent instance's **Add peers** action for that same torrent and enter the listener's reachable address, for example `10.20.0.1:6881`.

Bind to the WireGuard/LAN address when possible, or restrict the port with a firewall. The default `0.0.0.0` listens on all IPv4 interfaces. The program prints libtorrent alerts, but libtorrent handles the wire protocol; use a packet capture (e.g. Wireshark) if you need to inspect raw handshake bytes.
