# Changelog

## Unreleased

- Direct TLS WebSocket executable, externally loaded PEM chain/key, strict TOML configuration, and native process shutdown.
- Anonymous Unicode-normalized named rooms with equal participant authority, membership notifications, and automatic empty-room deletion.
- Timestamp-transparent play/stop echo and transient opaque MIDI fanout with queue-admission acknowledgments; no host, playback state, stored files, or replay.
- Process-wide and per-IP connection admission, bounded in-flight-aware outboxes, slow-client eviction, application/MIDI token buckets, combined handshake and unjoined/write deadlines, and matching-Pong heartbeat cleanup.
- Real TLS/WebSocket and subprocess coverage for room isolation/order, resource cleanup, protocol errors, shutdown, restart, certificate replacement, and log privacy.
- Strict string-only operation tags and startup rejection of malformed non-leaf certificate DER, with real WSS/executable regressions and surviving-session abort/concurrent-eviction coverage.
- Sample configuration and Linux systemd deployment instructions. No embedded NATS/NKEYS credentials, broker, reverse proxy, WebRTC, database, or account system.

No throughput, public CGNAT, NTP accuracy, or game-input timing claims are made by this release.
