# Gasbyte 1.2.0 release checklist

- **Status:** Local release gates pass; tag and publish pending
- **Release:** `1.2.0`
- **Base:** `main` at `beec6e0` plus the stream-column configuration branches
- **Last reviewed:** 2026-12-09
- **Previous release:** `1.1.0` — event triggers

## 1. Release scope

### Delivered

- Advanced per-stream column configuration in the web UI, API, and persisted stream settings.
- An advanced column modal lists every source column with all columns selected by default, supports
  selecting the columns to sync, and supports renaming each selected column for the destination.
- The column modal is available while choosing streams during connection creation and while adding
  streams to an existing connection, before the stream is persisted, as well as after configuration.
- Destination names default to the source names and can be reset from the same modal.
- Rename mappings persist in `stream_configs.column_renames` through `020_stream_column_renames.sql`.
- The engine applies renames to destination schema keys, selected fields, records, history, raw
  payloads, tombstone primary keys, and deduplicated writes.
- Validation rejects unknown or unselected renamed fields, reserved metadata targets, duplicate
  destination names, and non-portable identifiers.
- API create, add-stream, and patch paths accept `columnRenames`; generated OpenAPI documents the
  field.
- Browser-verified modal workflow containing selection, rename, required-column locking, duplicate
  target errors, save, and reload.
- Additive migration `020_stream_column_renames.sql`.

### Deferred and not claimed

- Automatic renaming or dropping of existing destination columns; DDL remains additive.
- Data backfill or migration for columns renamed after a previous sync.
- CLI flags for column selection or renaming; the API and web UI expose them.
- Automatic remapping of quality-check, transform, or lineage SQL that references source names.
- Type conversion controls per selected column.
- Multi-workspace isolation.
- Cluster, SSO, and provider-service gates that require live external environments.

## 2. Pre-tag gates

| Gate | Command | Result |
|---|---|---|
| Version references | `bun run verify` | Pass: all references at `1.2.0`; local documentation links pass |
| Type check | `bun run typecheck` | Pass |
| Full automated suite | `bun test` | Pass: 335 tests across 38 files; 305 pass, 30 live-service tests skipped, 0 fail |
| End-to-end smoke | `bun run scripts/e2e.ts` | Pass |
| Process HA | `bun run verify:ha-process` | Pass |
| Production UI build | `bun run web:build` | Pass |
| Static manifest parse | `bun scripts/verify-manifests.ts docker-compose.yml deploy/compose/docker-compose.yml deploy/helm/gasbyte/examples/oauth2-proxy/*.yaml` | Pass |
| Helm chart render | `helm lint` + `helm template` matrix in CI | Pending CI; Helm is not installed in this environment |
| Browser UI check | Demo app | Pass: configure columns before adding a stream, deselect a column, rename a column, add the stream, reload, run sync, inspect renamed destination columns; after-configuration modal and duplicate-name validation also pass |
| Cluster / SSO manual gates | [`TEST_PLAN.md`](TEST_PLAN.md) | Pending; requires Kubernetes and identity-provider access. Re-run if deployment, identity, or cluster behavior changed. |
| Git whitespace | `git diff --check` | Pass |

The 30 skipped tests require live MySQL, MariaDB, or BigQuery services; CI runs them when those
services are configured.

## 3. Upgrade and migration notes

- Migrations are forward-only and additive.
- `020_stream_column_renames.sql` adds `column_renames jsonb not null default '{}'`.
- Existing streams have no renames and continue to sync identity column names.
- Existing destination tables are not renamed or dropped. A newly renamed column is added
  additively; the old column remains until an operator removes it.
- Renamed primary keys continue to work for deduplicated writes and deletes because the engine maps
  the destination primary key.
- Workspace backups use table row copies, so the new column is included automatically.

## 4. Rollback notes

- The 1.1.x image runs on the new schema and ignores `stream_configs.column_renames`.
- Rolling back stops applying configured renames while leaving previously written renamed
  destination columns in place. Syncs resume using source column names.
- Full schema rollback has no down migration; restore the metadata database from a pre-upgrade
  snapshot. See [`ROLLBACK.md`](ROLLBACK.md).

## 5. Release steps

- [ ] Merge the feature branch to `main`.
- [ ] Confirm `bun run verify` reports `1.2.0` on the release commit.
- [ ] Tag `v1.2.0`.
- [ ] Run the release workflow and verify `verify` and `publish` jobs.
- [ ] Smoke-test the published image and chart, including amd64/arm64 indexes.
- [ ] Publish release notes with scope, upgrade/rollback notes, and deferrals. Draft:
      [`releases/1.2.0.md`](releases/1.2.0.md).
- [ ] Announce the 1.2.0 release.

## 6. Release notes outline

**Gasbyte 1.2.0 — advanced column configuration**

- Per-stream advanced column selection with every source column checked by default.
- Optional per-column destination renaming, including renamed primary keys and deduped writes.
- Modal workflow with required-column locking, reset, validation, and save.
- API field `columnRenames` and additive migration `020_stream_column_renames.sql`.
- Additive upgrade from 1.1.x; existing streams keep identity column configuration.
- Known limits: destination columns are not renamed in place, and quality/transform SQL must use
  destination names after a rename.
