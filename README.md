# Omni Game MIDI Relay

A Rust WSS relay for in-game instrument players. Participants agree on a room name in-game; no invitation link, account, host role, or embedded credentials are required.

The server forwards client-authored play/stop/MIDI packets. Playback, Cloudflare NTP (`time.cloudflare.com`), scheduling, MIDI import, and game input belong to the player, not this service.

## Build and run

Use a current stable Rust toolchain. Build on the deployment platform (a macOS binary is not a Linux binary):

```sh
cargo build --release --locked
./target/release/omni-game-midi-relay --help
./target/release/omni-game-midi-relay --config /etc/omni-game-midi-relay/config.toml
```

During development:

```sh
cargo run --release -- --config /absolute/path/to/config.toml
```

Copy [config.example.toml](config.example.toml) and set its listen address and existing PEM certificate chain/private-key paths. The relay terminates TLS itself through `tokio-rustls`; no Caddy or other reverse proxy is required. Port 443 must be free, or choose another port. A successful startup prints `event=listening port=N` to stderr. Invalid arguments/configuration/PEMs, a mismatched key, or a failed bind exit nonzero; there is no plaintext fallback.

A failed startup prints `event=startup_failed kind=…` with a `detail="…"` that names the failing setting, certificate or key field, or OS error. PEM text is never echoed, so a corrupt key file is reported only as malformed.

Use a hostname covered by the certificate, such as one matching your existing wildcard. Keep normal certificate-chain and hostname verification enabled in clients. Paths are resolved against the process working directory, so use absolute paths for deployment. Files are loaded once at startup: restart after certificate renewal. Existing connections are not hot-reloaded.

## Docker

The GitHub Actions workflow builds pull requests and publishes `ghcr.io/emizuki/omni-game-midi-relay:latest` on pushes to `main`; tags beginning with `v` are published under the same tag. Published images target `linux/amd64` and `linux/arm64`. Package visibility is managed in GitHub Packages.

Copy `config.example.toml` into a directory with your PEM files. Set `listen_addr` to `0.0.0.0:8443` and the PEM paths to `/etc/omni-game-midi-relay/tls/fullchain.pem` and `/etc/omni-game-midi-relay/tls/privkey.pem`. The directory and files must be readable by container UID/GID `65532`; do not make the private key world-readable.

```sh
docker run -d --name midi-relay --restart unless-stopped \
  -p 443:8443 \
  --mount type=bind,src=/absolute/path/to/config-directory,dst=/etc/omni-game-midi-relay,readonly \
  ghcr.io/emizuki/omni-game-midi-relay:latest
```

Mount the actual PEM files, not symlinks pointing outside the mounted directory. Restart the container after certificate renewal. For a local build, use `docker build -t midi-relay .` and substitute `midi-relay` for the image above.

## Connection and protocol

Connect to `wss://YOUR_HOST/ws` with WebSocket subprotocol `omni-game-midi-relay.v1`. `/ws` must be exact, with no query string. Wrong paths/query strings receive HTTP 404; a missing/unsupported subprotocol receives HTTP 400. No HTTP admin or health endpoint is provided.

Join and leave use strict JSON text messages:

```json
{"type":"join","room":"moonlit-07"}
```

```json
{"type":"leave"}
```

Room normalization is trim → NFC → Unicode default lowercase → NFC. Successful joins return the canonical room name/count; other members receive `members` updates. A participant must leave before joining another room on the same socket. Room names are not discovered or listed. Anyone in a room can play, stop, and share; the first participant has no special authority. Empty rooms disappear immediately, with no history on reuse.

| Binary command | Layout | Recipients |
|---|---|---|
| Play | `0x01` + signed i64 big-endian Unix nanoseconds (exactly 9 bytes) | All current room members, including sender |
| Stop | `0x02` (exactly 1 byte) | All current room members, including sender |
| MIDI | `0x03` + u16 big-endian filename byte count + UTF-8 basename + nonempty opaque file | Current room members except sender |

The filename is 1–255 UTF-8 bytes; path separators, control/format characters, and `.`/`..` are rejected. The relay does not parse MIDI content or interpret the Play timestamp. Past, negative, and distant-future timestamp bits are forwarded unchanged, without waiting for playback time.

`share_accepted.recipient_count` counts successful outbound queue admissions, **not** completed delivery, import, matching files, or readiness. Nothing is cached or replayed to late joiners; other members must share again if needed.

## Configuration and operating limits

The configuration is flat TOML. The three required fields are `listen_addr`, `tls_cert_chain_path`, and `tls_private_key_path`. Optional fields and their defaults are shown in the sample; unknown fields, zero/negative limits, incoherent bounds, impossible deadlines, and buffer arithmetic overflow are rejected. There is deliberately **no `max_rooms`**.

| Setting | Default | Scope |
|---|---:|---|
| `max_connections` | 1024 | All accepted TCP connections, including TLS/WS handshake, unjoined, joined, and closing |
| `max_connections_per_ip` | 32 | Same stages, per normalized peer IP |
| `max_members_per_room` | 16 | Current joined members |
| `max_text_bytes` | 1024 | Incoming assembled text |
| `max_midi_bytes` | 4194304 | MIDI content, excluding envelope |
| `outbound_queue_messages` | 64 | Queued plus in-flight application messages per connection |
| `outbound_queue_bytes` | 8388608 | Queued plus in-flight application payload bytes per connection |
| `messages_per_second` | 20 | Application-message token refill per second |
| `message_burst` | 40 | Initial/capped application tokens |
| `midi_messages_per_5_seconds` | 1 | Additional MIDI-token refill per five seconds |
| `midi_burst` | 2 | Initial/capped additional MIDI tokens |
| `handshake_timeout_seconds` | 10 | Combined TLS and WebSocket upgrade budget |
| `join_timeout_seconds` | 30 | Initially unjoined and after successful leave |
| `write_timeout_seconds` | 15 | Maximum send/flush budget; earlier active join/Pong deadlines also apply |
| `heartbeat_interval_seconds` | 20 | Server Ping interval; only one outstanding Ping |
| `heartbeat_timeout_seconds` | 40 | Matching Pong budget starting after Ping flush |

Application messages spend the first token bucket; valid MIDI also spends the additional bucket after membership validation. Ping/Pong/Close control frames do not spend either application budget. Recoverable errors do not restart the unjoined deadline. Only a Pong matching the outstanding eight-byte Ping payload clears its deadline; unrelated traffic cannot keep a dead connection alive.

Per-IP admission counts CGNAT users together. A large shared NAT can hit 32 even when the global budget has room; deliberately adjust that setting for your audience. IPv4-mapped IPv6 addresses share their IPv4 budget. Admission rejection closes the TCP socket before the TLS/WS upgrade, without an application response.

Outbound queues include the message currently being written. Room fanout never waits for a slow socket: overflow removes that member and requests disconnection, while healthy recipients continue. Application-level fanout clones shared byte storage, not a full MIDI buffer for every recipient. Failed/cancelled writes are terminal; an error or Close frame is best effort when the network/framing cannot carry it.

Startup requires the byte queue to fit both the largest MIDI envelope and a conservative serialized server-text response bound, including Unicode and JSON escaping. Incoming text limits are not substituted for outbound response size.

One WSS connection carries files and controls. A large transfer can delay subsequent play/stop, and TCP head-of-line blocking remains possible. Finish sharing before synchronized playback; there is no received/ready barrier. `1024` is an admission default, **not** a RAM/throughput/concurrent-upload capacity claim. TLS buffers and independently queued files still cost memory; measure the intended workload before advertising capacity.

Buffers are not shrunk after a large transfer. A connection that has sent a maximum-size MIDI keeps about one `max_midi_bytes` read buffer for its lifetime, and every connection that received one keeps about one `max_midi_bytes` write buffer. Observed locally on macOS arm64 over loopback: after one 4 MiB share to 15 recipients the idle process was about 66 MiB larger. Budget RAM for the file sizes your players actually exchange, or lower `max_midi_bytes`.

## Client responsibilities

- Synchronize the player's own clock with Cloudflare NTP; the server does not supply or validate time.
- Schedule from the echoed Play, not an independent optimistic local start; the relay echoes to the sender too.
- Handle replacement Play and late commands according to the player policy.
- Stop must cancel pending starts as well as active playback and release held game keys.
- Initiating leave or losing the connection must perform the same local cleanup. Stop applying old-room commands on leave; packets already admitted may arrive before `left`. Wait for `left` before joining another room.
- Reconnect is fresh membership: do not resume/replay an old command automatically.
- Validate received filenames/content/import limits in the actual player. A peer can send different files, lack a file, or ignore synchronization; this relay cannot establish readiness.

The old NATS player is a behavioral reference, not a compatible WSS client. AI inference and Windows key injection are outside this relay's scope; no miniature/fake player is shipped here.

## Linux service deployment

[deploy/omni-game-midi-relay.service](deploy/omni-game-midi-relay.service) is a systemd example, not an installer for macOS/Windows. Build/copy the appropriate Linux binary, create a dedicated service account, and install your reviewed configuration and the unit. Example administrative commands, to run on your own server:

```sh
sudo useradd --system --user-group --home-dir /nonexistent --shell /usr/sbin/nologin omni-game-midi-relay
sudo install -m 0755 target/release/omni-game-midi-relay /usr/local/bin/omni-game-midi-relay
sudo install -d -m 0750 -o root -g omni-game-midi-relay /etc/omni-game-midi-relay
sudo install -m 0640 -o root -g omni-game-midi-relay config.example.toml /etc/omni-game-midi-relay/config.toml
# Edit that config to use your actual listen address and existing PEM paths.
sudo install -m 0644 deploy/omni-game-midi-relay.service /etc/systemd/system/omni-game-midi-relay.service
sudo systemctl daemon-reload
sudo systemctl enable --now omni-game-midi-relay
sudo journalctl -u omni-game-midi-relay
```

Grant the dedicated account read access to the existing chain/key and traversal access to their directories, including symlink targets. Use deliberate deployment permissions/ACLs (for example a dedicated readable group and key mode 0640); **never make the private key world-readable** or break permissions for other services sharing the wildcard certificate. There is no certificate issuance/copy/renewal mechanism in this repository.

The unit grants only `CAP_NET_BIND_SERVICE` for port 443, uses a read-only system sandbox and `ProtectHome=true`, and raises `LimitNOFILE` to 4096 for sockets plus process overhead. PEMs under a protected home directory will not be readable: choose an operator-managed readable location or deliberately review the sandbox rather than silently disabling it. Check firewall/network access on the actual deployment.

Every admitted connection holds one file descriptor, so `LimitNOFILE` (or `ulimit -n` outside systemd) must exceed `max_connections` with a margin of at least 64 for the listener, signal handling, and open files; raise both together. If `accept()` fails anyway (descriptor or memory exhaustion), the relay logs `event=accept_failed os_error=N`, keeps every existing session, and retries after one second.

Restart after replacing renewed PEMs:

```sh
sudo systemctl restart omni-game-midi-relay
```

SIGTERM/Ctrl-C stops accepting, removes memberships, and attempts `server_shutdown`/Close 1001 on usable joined/unjoined connections. There is a five-second process drain, then remaining tasks are aborted/joined; the example systemd stop budget is seven seconds. The service manager's `Restart=on-failure` handles process failures; the binary has no internal restart loop.

## Security and logs

TLS authenticates the server, not room participants. Room names are convenience identifiers, not passwords/access control. Anyone who guesses a name can join, send commands, or submit a MIDI file. Limits reduce resource abuse, but do not provide identity, moderation, anti-cheat, guaranteed delivery, or perfect synchronization. No accounts, PINs, NATS/NKEYS, WebRTC/TURN, broker, database, or persisted room/file state are included.

Runtime logging uses static event/error classes and the bound port. Raw room names, filenames, payloads, private-key material, and peer IPs are not logged. Abrupt loss, broken frames, and backpressure can prevent a clean JSON/Close response; membership/resource cleanup must not depend on one.

Events are `listening`; `startup_failed` (above); `accept_failed os_error=N`; `session_closed reason=<error code>` when the relay ends a session by policy, including `server_shutdown`; `session_failed kind=<class>` for an I/O, WebSocket-library, or handshake failure; and `session_task_failed`. Closing a client for malformed WebSocket framing or invalid UTF-8 (close codes 1002/1007) is not logged. A peer that simply disconnects is not a failure, but every failed handshake is logged, so port scanners and TCP health checks appear as `session_failed kind=io`; rate-limit them at the log collector if that is noisy.

## Verification and release gates

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked
cargo build --release --locked
```

Permanent tests exercise protocol/resource boundaries, queue charges held during writes, live-heap accounting for queued packets, Unicode/strict JSON, concurrent ordering, actual TLS/WSS peers, non-reader eviction, lifecycle cleanup, accept failures at a descriptor limit, executable failure exits, SIGTERM, restart/certificate replacement, and actual log privacy.

Observed locally on macOS arm64: the quality gates above passed, and the release binary handled three independent Python WSS clients with normal strict TLS verification against a throwaway CA. Room isolation, timestamp-transparent echo, stop echo, MIDI sender exclusion, leave/rejoin without history, and a local pending-start cancellation/positive-start probe passed. Removing cancellation made the negative probe fail; restoration passed. A fresh release-binary regression smoke also confirmed malformed non-leaf DER rejection before listening, trusted WSS with valid non-leaf certificates, object-valued operation rejection with Close 1008, valid join/play/stop echo, shutdown Close 1001, and log privacy. SIGTERM exited successfully. Temporary keys, clients, and services were not shipped.

Local smoke is not public-network or game-input certification. Before release:

1. Run the real WSS smoke against your deployed certificate-covered hostname from a CGNAT network; record VPS/network/participant/payload details and observed results. Do not invent a public endpoint or disable certificate verification.
2. Measure idle/active connections and simultaneous distinct MIDI fanout for the capacity you intend to support.
3. In the actual rewritten Windows player, measure its Cloudflare NTP estimate, scheduled start/key injection, and held-key release after Stop/disconnect. A macOS debug log or local-clock callback cancellation probe does not establish this physical-game behavior.

These external CGNAT/capacity/Windows-player gates require the real deployment/player environment; the server repository alone cannot satisfy them.
