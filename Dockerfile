# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p tickcast-server \
    && cp target/release/tickcast /tickcast

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /tickcast /usr/local/bin/tickcast
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/tickcast"]
