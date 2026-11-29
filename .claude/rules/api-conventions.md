---
paths:
  - "crates/tickcast-protocol/**"
  - "crates/tickcast-server/src/http.rs"
  - "crates/tickcast-server/src/ws.rs"
  - "docs/protocol.md"
---

# Protocol and API conventions

- `tickcast-protocol` is the source of truth; `docs/protocol.md` mirrors it.
  Change both, plus `CHANGELOG.md`, in one commit.
- WebSocket frames are JSON objects tagged by `op`. Names are short
  `snake_case`: `sub`, `sub_ok`, `msg`, `err`. Field names stay short
  (`ch`, `seq`, `id`) because they are repeated in every frame.
- `data` is passed through as raw JSON, byte for byte. Never parse and
  re-serialize a published payload.
- Compatibility before 1.0: adding an optional field or a new `op` is fine.
  Renaming or removing one, or changing a meaning, is breaking: bump the minor
  version, note it under "Changed" in the changelog, and bump `v` in `hello`
  if old clients would misbehave.
- Request errors over WebSocket are `err` frames with a stable `code`; the
  connection stays open. Only authentication failure and abuse close it.
- HTTP routes are versioned under `/v1/`. Errors are `{"error": "..."}` with
  an accurate status code. `/healthz` and `/metrics` are unversioned.
- Every limit a client can hit is a named config flag with an environment
  variable (`TICKCAST_*`) and a row in the README table.
- Metric names start with `tickcast_`; counters end in `_total`.
