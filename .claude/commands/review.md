---
description: Review the current changes against Tickcast's rules before committing
---

Review the uncommitted changes (or `$ARGUMENTS` if a ref or path is given).

1. Run `git status` and `git diff` (plus `git diff --staged`) to see the change.
2. Run the three CI checks and report any failure verbatim:
   `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
   `cargo test --workspace`.
3. Hand the diff to the `code-reviewer` agent. If the diff touches `auth.rs`,
   `http.rs`, `ws.rs`, config or a workflow, also run the `security-auditor` agent.
4. Report findings most severe first, each with `file:line`, what breaks and
   a concrete fix. Say plainly when there is nothing to fix.

Do not edit files during a review unless asked to.
