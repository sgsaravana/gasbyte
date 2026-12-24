# Gasbyte 1.5.0-beta.2 release checklist

- **Status:** Release workflow completed verification and image publication; documentation updated
- **Release:** `1.5.0-beta.2`
- **Tag:** `v1.5.0-beta.2`
- **Base:** `main` at `1300c08` (tag `v1.5.0-beta.2`)
- **Last reviewed:** 2026-12-24
- **Previous release:** `v1.5.0-beta.1`
- **Release notes:** [`releases/1.5.0-beta.2.md`](releases/1.5.0-beta.2.md)
- **GitHub release:** <https://github.com/sgsaravana/gasbyte/releases/tag/v1.5.0-beta.2>

## 1. Release scope

<!-- Release notes generated using configuration in .github/release.yml at main -->

## What's Changed
### Features
* Add entire-row payloads and source-record transformation preview by @github-actions[bot] in https://github.com/sgsaravana/gasbyte/pull/151


**Full Changelog**: https://github.com/sgsaravana/gasbyte/compare/v1.5.0-beta.1...v1.5.0-beta.2

## 2. Pre-tag gates

The reusable CI workflow passed on `v1.5.0-beta.2` before this release image was published.

| Gate | Command | Result |
|---|---|---|
| Type check | `bun run typecheck` | Pass |
| Version references and documentation links | `bun run verify` | Pass |
| Automated suite | `bun test` | Pass |
| End-to-end smoke | `bun run scripts/e2e.ts` | Pass |
| Production build | `bun run build` | Pass |
| Helm lint/render and manifest parse | Helm matrix + `bun scripts/verify-manifests.ts` | Pass |
| Process-level HA failover | `bun run verify:ha-process` | Pass |

Browser UI, cluster, SSO, and published-image smoke checks are not automated by this workflow; run them when the release changes those surfaces.

## 3. Upgrade and migration notes

- Migrations added in this release:
  - `src/db/migrations/027_payload_transform_payload_shape.sql`
- Migrations are forward-only and additive; take a metadata database backup before upgrading.
- Upgrade instructions and behavior changes are described in the published release notes above and in the GitHub release.
- Review [`ROLLBACK.md`](ROLLBACK.md) before changing image tags or restoring a database.

## 4. Rollback notes

Follow [`ROLLBACK.md`](ROLLBACK.md). The previous image (`v1.5.0-beta.1`) can run on additive schema changes and ignores tables and columns it does not know about; features introduced in this release stop until re-upgrade. Restoring a pre-upgrade schema requires restoring the metadata database from a snapshot.

## 5. Release steps

- [x] Merge the release scope to `main`
- [x] Tag `v1.5.0-beta.2` and pass CI verification
- [x] Build and publish the container image
- [x] Publish the GitHub release
- [x] Generate release notes and refresh this checklist
- [x] Apply version and documentation updates to `main` (or open the release update PR)
- [ ] Run manual post-release smoke checks when applicable
- [ ] Announce the release

## 6. Release notes outline

See [`releases/1.5.0-beta.2.md`](releases/1.5.0-beta.2.md).
