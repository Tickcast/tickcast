---
name: release
description: Cut a Tickcast release - bump the version, finalize the changelog, tag, and let CI publish binaries to GitHub Releases. Use when asked to release, publish, tag or ship a new version.
---

# Releasing Tickcast

A release is a `vX.Y.Z` git tag. Pushing the tag runs
`.github/workflows/release.yml`, which builds the binaries and creates the
GitHub release with notes taken from `CHANGELOG.md`.

Pushing a tag is public and cannot be cleanly undone. Confirm the version
number with the user before step 6.

## Steps

1. **Pick the version** (see `versioning.md` in this folder).
2. **Start clean**: on `main`, up to date, `git status` empty, CI green on
   the latest commit (`gh run list --branch main --limit 1`).
3. **Bump** `appVersion` in `deploy/helm/tickcast/Chart.yaml` to the new
   version, and the chart's own `version` if anything in the chart changed.
   Then bump `version` under `[workspace.package]` in the root `Cargo.toml`
   and the two `tickcast-*` versions under `[workspace.dependencies]`.
   Run `cargo check --workspace` so `Cargo.lock` follows.
4. **Changelog**: rename "Unreleased" content into `## [X.Y.Z] - YYYY-MM-DD`,
   leave an empty "Unreleased" above it, and update the compare links at the
   bottom. The release workflow fails if this section is missing or empty.
5. **Verify**: fmt check, clippy with `-D warnings`, full test suite.
6. **Commit and tag**:
   ```sh
   git commit -am "chore: release vX.Y.Z"
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin main vX.Y.Z
   ```
7. **Watch**: `gh run watch` on the Release workflow, then check
   `gh release view vX.Y.Z` lists three archives with checksums, and that
   `docker manifest inspect ghcr.io/tickcast/tickcast:X.Y.Z` lists amd64 and
   arm64. After the first release with an image, the package on GitHub
   starts private: an organisation owner makes it public once, in the
   package's settings.

## If the workflow fails

Fix forward: delete the tag locally and remotely only if no release was
created, fix the problem on `main`, and tag again. Never move a tag that
already has a published release; cut `X.Y.(Z+1)` instead.
