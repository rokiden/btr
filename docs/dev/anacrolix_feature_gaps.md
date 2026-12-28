# Relay requirements for anacrolix/torrent

Target: `../anacrolix-torrent`, based on v1.66.2. Use application-defined peer classes, such as master and swarm.

## Per-class seeding control

Enable or disable piece availability advertisements and data uploads for each class. For example, masters see and can download available pieces; swarm peers see no available pieces and cannot download from us. Disabling seeding must not prevent us from downloading from that class.

Apply availability control to both initial availability and subsequent updates.

## Advanced optional features

- Protocol-correct handling of requests for denied or unavailable pieces, including behavior when Fast Extension is unavailable.

Preserve existing behavior when these capabilities are not configured. Verify current support before changing the library.
