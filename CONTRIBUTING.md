# Contributing

Thanks for looking. Bug reports, benchmarks on your hardware and pull requests
are all welcome.

## Building

You need a current stable Rust toolchain.

```sh
cargo build
cargo test --workspace
```

## Before opening a pull request

CI runs exactly these, and all three must pass:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Ground rules

- `unsafe` is forbidden across the workspace.
- New behaviour comes with a test. Hub logic is unit-tested in `tickcast-core`;
  anything a client can observe gets an end-to-end test in
  `crates/tickcast-server/tests/e2e.rs`.
- A protocol change updates `tickcast-protocol`, `docs/protocol.md` and
  `CHANGELOG.md` in the same pull request.
- Performance claims come with the `tickcast-bench` command that reproduces them.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/):
`feat: ...`, `fix: ...`, `perf: ...`, `docs: ...`, `chore: ...`.
