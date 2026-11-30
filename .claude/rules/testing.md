---
paths:
  - "crates/**/*.rs"
---

# Testing

- Every behaviour change ships with a test that fails without it.
- **Hub logic** → unit tests next to the code in `tickcast-core/src/hub.rs`.
  They use a plain `u64` as the frame type; no sockets.
- **Anything a client can observe** → an end-to-end test in
  `crates/tickcast-server/tests/e2e.rs`. Those start a real server on
  `127.0.0.1:0` and talk to it with a real WebSocket client and real HTTP.
  Pusher compatibility has its own file, `tests/pusher.rs`, and
  `compat/pusher` checks the same behaviour through Pusher's own libraries.
- **Wire format** → serialization tests in `tickcast-protocol` that assert the
  exact JSON string.
- Test names state the behaviour: `drop_policy_skips_frame_for_full_queue`,
  not `test_publish_2`.
- No sleeps to wait for something to happen. Await the frame with a timeout
  (see `next_frame` in `e2e.rs`).
- Tests must pass when run in parallel: never bind a fixed port.
- Performance changes are checked with `tickcast-bench` before and after; put
  both results in the pull request description.
