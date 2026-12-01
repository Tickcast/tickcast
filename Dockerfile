# syntax=docker/dockerfile:1

# Builds the `tickcast` binary from source. Release images are not built from
# this file: they take the binaries the release workflow already built, with
# Dockerfile.release, so both files must end in the same image.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p tickcast-server \
    && cp target/release/tickcast /tickcast

# No shell, no package manager; runs as user 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.title="Tickcast" \
      org.opencontainers.image.description="Self-hosted realtime WebSocket fan-out gateway" \
      org.opencontainers.image.source="https://github.com/Tickcast/tickcast" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /tickcast /usr/local/bin/tickcast
COPY LICENSE /usr/share/doc/tickcast/LICENSE
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/tickcast"]
