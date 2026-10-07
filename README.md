# Omni Game MIDI Relay

Anonymous named-room WSS relay for in-game instrument players. The relay forwards client-authored play/stop/MIDI packets; playback, NTP and game input belong to clients.

## Development

```sh
cargo test
```

Run with externally supplied PEM certificate chain and private key:

```sh
cargo run --release -- --config /etc/omni-game-midi-relay/config.toml
```

The executable serves TLS directly on `/ws` and requires the `omni-game-midi-relay.v1` WebSocket subprotocol. Rooms are anonymous and open to anyone who knows their name; there are no embedded credentials or client accounts.
