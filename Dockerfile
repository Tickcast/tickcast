# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p fanout-server \
    && cp target/release/fanout /fanout

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /fanout /usr/local/bin/fanout
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/fanout"]
