# Omni Game MIDI Relay

[Omni Game MIDI Player](https://github.com/emizuki/omni-game-midi-player) uses this WebSocket server for **Play Together**. When you start a song, the relay sends the same start time to everyone in the room, including you. The app handles timing and key presses on each computer.

**Share to room** sends a MIDI file to the other players in the room. The relay doesn't keep a copy, so if someone joins late, share the file again.

Rooms have no host or password. Anyone who knows the room name can join, share files, and start or stop a song.

## Run locally

With stable Rust installed:

```sh
git clone https://github.com/emizuki/omni-game-midi-relay.git
cd omni-game-midi-relay
cargo run --release --locked -- --config config.example.toml
```

The [example configuration](config.example.toml) listens on `ws://127.0.0.1:8080/ws` and allows up to 16 players per room and 4 MiB per file.

## Docker

Copy `config.example.toml` to `config.toml` and set `listen_addr = "0.0.0.0:8080"` in the copy. This lets the relay listen on all interfaces inside the container while keeping the port local to the host:

```sh
docker run --rm -p 127.0.0.1:8080:8080 \
  --mount "type=bind,src=$PWD/config.toml,dst=/etc/omni-game-midi-relay/config.toml,readonly" \
  ghcr.io/emizuki/omni-game-midi-relay:latest
```

Make sure UID `65532` can read `config.toml`. To run the relay on Linux without Docker, see the [systemd unit](deploy/omni-game-midi-relay.service).

## Reverse proxy

The relay speaks plain WebSocket. Keep its port private and terminate TLS at a reverse proxy. Forward `/ws` with WebSocket upgrades enabled. Clients connect to `wss://your-host/ws` with the `omni-game-midi-relay.v2` subprotocol.

By default, all connections through one proxy share its IP limit. To apply the limit per client IP instead:

1. Set `trusted_proxy_ip` to the proxy's address as seen by the relay.
2. Have the proxy **overwrite** `X-Forwarded-For` with a single client IP. Don't append to an existing header.
