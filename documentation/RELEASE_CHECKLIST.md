# Gasbyte 1.4.3 release checklist

- **Status:** Release prepared; tag, CI verification, and image publication pending
- **Release:** `1.4.3`
- **Tag:** `v1.4.3`
- **Base:** `main` at `9639b08` (target tag `v1.4.3`)
- **Last reviewed:** 2026-12-22
- **Previous release:** `v1.4.2`
- **Release notes:** [`releases/1.4.3.md`](releases/1.4.3.md)
- **GitHub release:** <https://github.com/sgsaravana/gasbyte/releases/tag/v1.4.3>

## 1. Release scope

## What's Changed
### Features
* Support BigQuery post-load transforms and quality checks by @github-actions[bot] in https://github.com/sgsaravana/gasbyte/pull/139
### Fixes
* fix: resolve Typeform admin URLs and diagnose form 404s by @github-actions[bot] in https://github.com/sgsaravana/gasbyte/pull/138
* fix(postgres): reconnect dropped connections and retry them by @github-actions[bot] in https://github.com/sgsaravana/gasbyte/pull/140


**Full Changelog**: https://github.com/sgsaravana/gasbyte/compare/v1.4.2...v1.4.3

## 2. Pre-tag gates

The reusable CI workflow must pass on `v1.4.3` before this release image is published.

| Gate | Command | Result |
|---|---|---|
| Type check | `bun run typecheck` | Pending CI on tag |
| Version references and documentation links | `bun run verify` | Pending CI on tag |
| Automated suite | `bun test` | Pending CI on tag |
| End-to-end smoke | `bun run scripts/e2e.ts` | Pending CI on tag |
| Production build | `bun run build` | Pending CI on tag |
| Helm lint/render and manifest parse | Helm matrix + `bun scripts/verify-manifests.ts` | Pending CI on tag |
| Process-level HA failover | `bun run verify:ha-process` | Pending CI on tag |

Browser UI, cluster, SSO, and published-image smoke checks are not automated by this workflow; run them when the release changes those surfaces.

## 3. Upgrade and migration notes

- No new database migrations were added in this release.
- Migrations are forward-only and additive; take a metadata database backup before upgrading.
- Upgrade instructions and behavior changes are described in the published release notes above and in the GitHub release.
- Review [`ROLLBACK.md`](ROLLBACK.md) before changing image tags or restoring a database.

## 4. Rollback notes

Follow [`ROLLBACK.md`](ROLLBACK.md). The previous image (`v1.4.2`) can run on additive schema changes and ignores tables and columns it does not know about; features introduced in this release stop until re-upgrade. Restoring a pre-upgrade schema requires restoring the metadata database from a snapshot.

## 5. Release steps

- [x] Merge the release scope to `main`
- [ ] Tag `v1.4.3` and pass CI verification
- [ ] Build and publish the container image
- [ ] Publish the GitHub release
- [ ] Generate release notes and refresh this checklist
- [ ] Apply version and documentation updates to `main` (or open the release update PR)
- [ ] Run manual post-release smoke checks when applicable
- [ ] Announce the release

## 6. Release notes outline

See [`releases/1.4.3.md`](releases/1.4.3.md).
