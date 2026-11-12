# Changelog

## Unreleased

- Multi-stage Docker image and GitHub Actions publishing to GitHub Container Registry.
- Direct TLS WebSocket executable, externally loaded PEM chain/key, strict TOML configuration, and native process shutdown.
- Anonymous Unicode-normalized named rooms with equal participant authority, membership notifications, and automatic empty-room deletion.
- Timestamp-transparent play/stop echo and transient opaque MIDI fanout with queue-admission acknowledgments; no host, playback state, stored files, or replay.
- Process-wide and per-IP connection admission, bounded in-flight-aware outboxes, slow-client eviction, application/MIDI token buckets, combined handshake and unjoined/write deadlines, and matching-Pong heartbeat cleanup.
- Real TLS/WebSocket and subprocess coverage for room isolation/order, resource cleanup, protocol errors, shutdown, restart, certificate replacement, and log privacy.
- Strict string-only operation tags and startup rejection of malformed non-leaf certificate DER, with real WSS/executable regressions and surviving-session abort/concurrent-eviction coverage.
- Sample configuration and Linux systemd deployment instructions. No embedded NATS/NKEYS credentials, broker, reverse proxy, WebRTC, database, or account system.
- Fixed queue accounting: a relayed Play, Stop, or MIDI no longer pins the sender's multi-MiB read buffer (measured: 121 MiB retained for 30 Plays against a ~4 MiB accounted queue). Accepted packets are copied once before fanout.
- Fixed `accept()` errors ending the process: they are logged as `accept_failed` and retried after one second while existing sessions continue.
- Startup failures state their cause (`detail="…"`: TOML line and reason, certificate or key field, OS error) without echoing PEM text.
- Policy closes are logged as `session_closed reason=<error code>`, and a peer that disconnects without a WebSocket Close is no longer reported as a failure.
- Replaced the unmaintained `rustls-pemfile` (RUSTSEC-2025-0134) with the PEM parser in `rustls-pki-types`.

No throughput, public CGNAT, NTP accuracy, or game-input timing claims are made by this release.
