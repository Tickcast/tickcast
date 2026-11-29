# Choosing the version

Tickcast follows Semantic Versioning. Before 1.0 the rules are:

| Change | Bump |
|---|---|
| Bug fix, performance work, docs; no behaviour a client or operator relies on changes | patch (`0.1.0 → 0.1.1`) |
| New feature, new flag, new optional protocol field or `op` | minor (`0.1.1 → 0.2.0`) |
| Breaking protocol, HTTP API, flag or default change | minor, with a "Changed" entry that starts with **Breaking:** |

After 1.0, breaking changes require a major bump.

All four crates share one version from `[workspace.package]`.
