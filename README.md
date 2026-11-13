# Omni Game MIDI Relay

A Rust WebSocket relay for in-game instrument players, intended to run behind a TLS-terminating reverse proxy. Participants agree on a room name in-game; no invitation link, account, host role, or embedded credentials are required.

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

Copy [config.example.toml](config.example.toml) and set its listen address. The relay serves **plaintext WebSocket**; do not expose it to the public network. Put a reverse proxy such as Envoy in front to terminate TLS, allow WebSocket upgrades, and forward `/ws` to the relay. Keep the upstream connection on a trusted private network and configure proxy timeouts for long-lived connections.

A successful startup prints `event=listening port=N` to stderr. Invalid arguments/configuration or a failed bind exit nonzero, with `event=startup_failed kind=…` and a `detail="…"` naming the error.

Clients should use a certificate-covered hostname and normal certificate-chain and hostname verification. The proxy, not the relay, manages certificate renewal.

## Docker

The GitHub Actions workflow builds pull requests and publishes `ghcr.io/emizuki/omni-game-midi-relay:latest` on pushes to `main`; tags beginning with `v` are published under the same tag. Published images target `linux/amd64` and `linux/arm64`. Package visibility is managed in GitHub Packages.

Copy `config.example.toml` to a local file and set `listen_addr = "0.0.0.0:8080"` so the container can receive traffic. Bind the published port to loopback and point the host's reverse proxy at `127.0.0.1:8080`:

```sh
docker run -d --name midi-relay --restart unless-stopped \
  -p 127.0.0.1:8080:8080 \
  --mount type=bind,src=/absolute/path/to/config.toml,dst=/etc/omni-game-midi-relay/config.toml,readonly \
  ghcr.io/emizuki/omni-game-midi-relay:latest
```

For a local build, use `docker build -t midi-relay .` and substitute `midi-relay` for the image above. The container runs as UID/GID `65532`; the configuration file must be readable by that user.

## Connection and protocol

Connect to `wss://YOUR_HOST/ws` with WebSocket subprotocol `omni-game-midi-relay.v2`. `/ws` must be exact, with no query string. Wrong paths/query strings receive HTTP 404; a missing/unsupported subprotocol receives HTTP 400. The v1 subprotocol is no longer accepted. No HTTP admin or health endpoint is provided.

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
| Stop | `0x02` + opaque 16-byte command ID (exactly 17 bytes) | All current room members, including sender |
| MIDI | `0x03` + u16 big-endian filename byte count + UTF-8 basename + nonempty opaque file | Current room members except sender |

The filename is 1–255 UTF-8 bytes; path separators, control/format characters, and `.`/`..` are rejected. The relay does not parse MIDI content or interpret the Play timestamp. Past, negative, and distant-future timestamp bits are forwarded unchanged, without waiting for playback time.

The initiating client generates a fresh unpredictable Stop ID and matches its echoed Stop to that ID. The relay forwards the ID unchanged, keeps no ID state and does not authenticate it. This is a breaking change from the former one-byte Stop; v1 clients cannot connect.

`share_accepted.recipient_count` counts successful outbound queue admissions, **not** completed delivery, import, matching files, or readiness. Nothing is cached or replayed to late joiners; other members must share again if needed.

## Configuration and operating limits

The configuration is flat TOML. The only required field is `listen_addr`. Optional fields and their defaults are shown in the sample; unknown fields (including the former TLS fields), zero/negative limits, incoherent bounds, impossible deadlines, and buffer arithmetic overflow are rejected. There is deliberately **no `max_rooms`**.

| Setting | Default | Scope |
|---|---:|---|
| `max_connections` | 1024 | All accepted TCP connections, including WebSocket handshake, unjoined, joined, and closing |
| `max_connections_per_ip` | 32 | Direct TCP peers and client IPs supplied by the trusted proxy |
| `max_members_per_room` | 16 | Current joined members |
| `max_text_bytes` | 1024 | Incoming assembled text |
| `max_midi_bytes` | 4194304 | MIDI content, excluding envelope |
| `outbound_queue_messages` | 64 | Queued plus in-flight application messages per connection |
| `outbound_queue_bytes` | 8388608 | Queued plus in-flight application payload bytes per connection |
| `messages_per_second` | 20 | Application-message token refill per second |
| `message_burst` | 40 | Initial/capped application tokens |
| `midi_messages_per_5_seconds` | 1 | Additional MIDI-token refill per five seconds |
| `midi_burst` | 2 | Initial/capped additional MIDI tokens |
| `handshake_timeout_seconds` | 10 | WebSocket upgrade budget |
| `join_timeout_seconds` | 30 | Initially unjoined and after successful leave |
| `write_timeout_seconds` | 15 | Maximum send/flush budget; earlier active join/Pong deadlines also apply |
| `heartbeat_interval_seconds` | 20 | Server Ping interval; only one outstanding Ping |
| `heartbeat_timeout_seconds` | 40 | Matching Pong budget starting after Ping flush |

Application messages spend the first token bucket; valid MIDI also spends the additional bucket after membership validation. Ping/Pong/Close control frames do not spend either application budget. Recoverable errors do not restart the unjoined deadline. Only a Pong matching the outstanding eight-byte Ping payload clears its deadline; unrelated traffic cannot keep a dead connection alive.

By default per-IP admission uses the TCP peer and ignores forwarded headers. To use a reverse proxy, set `trusted_proxy_ip` to its **actual TCP source IP as seen by the relay**, and configure the proxy to overwrite `X-Forwarded-For` with exactly one client IP, never append or preserve a client-supplied value. The proxy and its network path must be trusted: any process able to connect from that source IP can forge client identities. Direct untrusted peers cannot supply an identity. A trusted proxy request with a missing, repeated, malformed, or comma-separated header is rejected; a client over its limit receives HTTP 429. Pending proxy handshakes count toward the global limit, but not a per-IP limit until the header is received.

For Envoy, add the following to the relay virtual host, using the direct downstream address only when Envoy is the public edge (no preceding proxy):

```yaml
request_headers_to_add:
  - header: { key: x-forwarded-for, value: "%DOWNSTREAM_DIRECT_REMOTE_ADDRESS_WITHOUT_PORT%" }
    append_action: OVERWRITE_IF_EXISTS_OR_ADD
```

CGNAT users share an IP budget; IPv4-mapped IPv6 addresses share their IPv4 budget. Direct per-IP admission rejection closes TCP before the WebSocket upgrade.

Outbound queues include the message currently being written. Room fanout never waits for a slow socket: overflow removes that member and requests disconnection, while healthy recipients continue. Application-level fanout clones shared byte storage, not a full MIDI buffer for every recipient. Failed/cancelled writes are terminal; an error or Close frame is best effort when the network/framing cannot carry it.

Startup requires the byte queue to fit both the largest MIDI envelope and a conservative serialized server-text response bound, including Unicode and JSON escaping. Incoming text limits are not substituted for outbound response size.

One WebSocket connection carries files and controls. A large transfer can delay subsequent play/stop, and TCP head-of-line blocking remains possible. Finish sharing before synchronized playback; there is no received/ready barrier. `1024` is an admission default, **not** a RAM/throughput/concurrent-upload capacity claim. Independently queued files still cost memory; measure the intended workload before advertising capacity.

Buffers are not shrunk after a large transfer. A connection that has sent a maximum-size MIDI keeps about one `max_midi_bytes` read buffer for its lifetime, and every connection that received one keeps about one `max_midi_bytes` write buffer. Observed locally on macOS arm64 over loopback: after one 4 MiB share to 15 recipients the idle process was about 66 MiB larger. Budget RAM for the file sizes your players actually exchange, or lower `max_midi_bytes`.

## Client responsibilities

- Synchronize the player's own clock with Cloudflare NTP; the server does not supply or validate time.
- Schedule from the echoed Play, not an independent optimistic local start; the relay echoes to the sender too.
- Handle replacement Play and late commands according to the player policy.
- Stop must cancel pending starts as well as active playback and release held game keys.
- A locally initiated Stop must release held keys immediately and suppress incoming Play until the echoed Stop with the same ID arrives. Other participants' Stop IDs do not clear that barrier. Apply control packets in receive order; if sending fails or the connection is lost, clean up and do not assume others received Stop. Large file transfers can delay the echo.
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
# Edit that config if the proxy needs a different private listen address.
sudo install -m 0644 deploy/omni-game-midi-relay.service /etc/systemd/system/omni-game-midi-relay.service
sudo systemctl daemon-reload
sudo systemctl enable --now omni-game-midi-relay
sudo journalctl -u omni-game-midi-relay
```

The unit uses a read-only system sandbox and `ProtectHome=true`, and raises `LimitNOFILE` to 4096 for sockets plus process overhead. Check firewall and proxy access on the actual deployment.

Every admitted connection holds one file descriptor, so `LimitNOFILE` (or `ulimit -n` outside systemd) must exceed `max_connections` with a margin of at least 64 for the listener, signal handling, and open files; raise both together. If `accept()` fails anyway (descriptor or memory exhaustion), the relay logs `event=accept_failed os_error=N`, keeps every existing session, and retries after one second.

SIGTERM/Ctrl-C stops accepting, removes memberships, and attempts `server_shutdown`/Close 1001 on usable joined/unjoined connections. There is a five-second process drain, then remaining tasks are aborted/joined; the example systemd stop budget is seven seconds. The service manager's `Restart=on-failure` handles process failures; the binary has no internal restart loop.

## Security and logs

TLS at the proxy authenticates the server, not room participants. Room names are convenience identifiers, not passwords/access control. Anyone who guesses a name can join, send commands, or submit a MIDI file. Limits reduce resource abuse, but do not provide identity, moderation, anti-cheat, guaranteed delivery, or perfect synchronization. No accounts, PINs, NATS/NKEYS, WebRTC/TURN, broker, database, or persisted room/file state are included.

Runtime logging uses static event/error classes and the bound port. Raw room names, filenames, payloads, and peer IPs are not logged. Abrupt loss, broken frames, and backpressure can prevent a clean JSON/Close response; membership/resource cleanup must not depend on one.

Events are `listening`; `startup_failed` (above); `accept_failed os_error=N`; `session_closed reason=<error code>` when the relay ends a session by policy, including `server_shutdown`; `session_failed kind=<class>` for an I/O, WebSocket-library, or handshake failure; and `session_task_failed`. Closing a client for malformed WebSocket framing or invalid UTF-8 (close codes 1002/1007) is not logged. A peer that simply disconnects is not a failure, but every failed handshake is logged, so port scanners and TCP health checks appear as `session_failed kind=io`; rate-limit them at the log collector if that is noisy.

## Verification and release gates

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked
cargo build --release --locked
```

Permanent tests exercise protocol/resource boundaries, queue charges held during writes, live-heap accounting for queued packets, Unicode/strict JSON, concurrent ordering, WebSocket peers, non-reader eviction, lifecycle cleanup, accept failures at a descriptor limit, executable failure exits, SIGTERM, restart, and log privacy.

Local smoke is not public-network or game-input certification. Before release:

1. Run the real WSS smoke against your deployed certificate-covered hostname from a CGNAT network; record VPS/network/participant/payload details and observed results. Do not invent a public endpoint or disable certificate verification.
2. Measure idle/active connections and simultaneous distinct MIDI fanout for the capacity you intend to support.
3. In the actual rewritten Windows player, measure its Cloudflare NTP estimate, scheduled start/key injection, and held-key release after Stop/disconnect. A macOS debug log or local-clock callback cancellation probe does not establish this physical-game behavior.

These external CGNAT/capacity/Windows-player gates require the real deployment/player environment; the server repository alone cannot satisfy them.
