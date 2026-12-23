from __future__ import annotations

import argparse
import re
import tempfile
import time

import libtorrent as lt


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Idle libtorrent peer for testing a BitTorrent handshake"
    )
    parser.add_argument(
        "info_hash",
        help="40-character v1 info hash of the torrent on the main client",
    )
    parser.add_argument(
        "--listen-address",
        default="0.0.0.0",
        help="local address to bind (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=6881,
        help="TCP/UDP listen port (default: 6881)",
    )
    args = parser.parse_args()

    if not re.fullmatch(r"[0-9a-fA-F]{40}", args.info_hash):
        parser.error("info_hash must be a 40-character hexadecimal v1 info hash")
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")

    session = lt.session(
        {
            "listen_interfaces": f"{args.listen_address}:{args.port}",
            "enable_dht": False,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "alert_mask": (
                lt.alert.category_t.peer_notification
                | lt.alert.category_t.error_notification
                | lt.alert.category_t.peer_log_notification
            ),
        }
    )

    # Register only the torrent identity. No tracker/DHT discovery is enabled,
    # and upload mode prevents libtorrent from requesting torrent pieces.
    magnet = f"magnet:?xt=urn:btih:{args.info_hash}"
    params = lt.parse_magnet_uri(magnet)
    params.save_path = tempfile.gettempdir()
    params.flags |= lt.torrent_flags.upload_mode
    torrent = session.add_torrent(params)

    print(f"Idle peer for {args.info_hash}")
    print(f"Listening on {args.listen_address}:{session.listen_port()}")
    print("Add this endpoint as a peer for the same torrent; Ctrl+C to stop.")

    try:
        while True:
            for alert in session.pop_alerts():
                print(f"[{alert.what()}] {alert.message()}", flush=True)
            time.sleep(0.25)
    except KeyboardInterrupt:
        print("\nShutting down.")


if __name__ == "__main__":
    main()
