---
description: Fix a GitHub issue end to end
argument-hint: <issue number>
---

Fix issue #$ARGUMENTS in `Tickcast/tickcast`.

1. Read it: `gh issue view $ARGUMENTS --comments`.
2. Reproduce it with a failing test first (unit test in `tickcast-core`, or an
   e2e test in `crates/tickcast-server/tests/e2e.rs` if a client can observe it).
3. Fix the root cause, not the symptom. Keep the change as small as it can be.
4. Run fmt, clippy and the full test suite.
5. Add a line under "Unreleased" in `CHANGELOG.md` if users can notice the change.
6. Create a branch `fix/$ARGUMENTS-short-name`, commit as
   `fix: <what changed> (#$ARGUMENTS)`, and stop. Show the diff and ask before pushing.
