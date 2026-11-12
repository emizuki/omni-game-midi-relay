FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /app/target/release/omni-game-midi-relay /usr/local/bin/omni-game-midi-relay
USER 65532:65532
ENTRYPOINT ["omni-game-midi-relay"]
CMD ["--config", "/etc/omni-game-midi-relay/config.toml"]
