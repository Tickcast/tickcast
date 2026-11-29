---
paths:
  - "crates/**/*.rs"
---

# Rust code style

- Format with `cargo fmt`; lint with `cargo clippy --workspace --all-targets -- -D warnings`.
  Fix the cause of a lint; `#[allow]` needs a comment saying why.
- `unsafe` is forbidden. `unwrap()` is for tests only; in library code return
  an error, and use `expect("reason")` only for a real invariant.
- Errors: `thiserror` enums in library crates, `anyhow` only at binary edges
  (`main.rs`, `Server::bind/serve`, the bench tool).
- Visibility: default to private, then `pub(crate)`. Every `pub` item is part
  of the API and needs a doc comment (`missing_docs` is on).
- One responsibility per module. If a file needs a table of contents, split it.
- Comments explain why, not what. No commented-out code.
- Hot path (`Hub::publish`, the connection loop in `ws.rs`): no blocking, no
  `.await` under a lock, no allocation per subscriber. Encode once, clone the
  reference-counted frame.
- New dependencies need a reason. Prefer `default-features = false` and
  declare the version once in the workspace `Cargo.toml`.
