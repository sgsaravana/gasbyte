# Rolling back a Gasbyte release

**Applies to:** `1.0.0-beta.13` and later. This document covers the release image, workspace
configuration, and the metadata schema.

Migrations are **forward-only**. There are no down migrations, so the supported rollback depends on
what changed:

| Situation | Supported action |
|---|---|
| New image is unhealthy; no schema migrations were applied | Redeploy the previous image tag. |
| Configuration or checkpoints were damaged | Restore from a `gb admin export` bundle. |
| New migrations were applied and must be undone | Restore the metadata database from a snapshot or point-in-time backup. |

## Why the image can usually be rolled back

`migrate()` applies versioned SQL files tracked in `schema_migrations` under a session advisory lock,
so every process can start against the same schema exactly once. The shipped migrations are additive
or constraint-relaxing:

- new tables and nullable/defaulted columns;
- widened `CHECK` constraints (drop and re-add);
- index rebuilds.

No migration drops a table or column, truncates, deletes rows, or renames objects. An older image
therefore runs on a newer schema: it ignores tables and columns it does not know about. This invariant
is enforced by `tests/unit/migration-safety.test.ts`; a destructive migration fails that test and must
update this document and the release plan first.

The invariant does not make every rollback lossless. Rows written by the newer image remain in the
database. New enum-like values (for example a new delete mode) may be unknown to the older image, and
new connections or schedules created by it may not be editable until the newer image is restored.
Treat an image rollback as "stop the incident", then re-upgrade.

### 1.1.0 event-trigger additions

Migrations `017_event_triggers.sql` and `018_event_filters_inbound.sql` add event triggers,
connection bindings, delivery history, filters, and inbound webhooks. They are additive:

- an older image ignores the new tables and columns;
- event delivery and inbound webhooks stop after the rollback;
- legacy alert channels continue through the older code path;
- trigger definitions and bindings remain in the database and work again after re-upgrade;
- event, delivery, and inbound request history is operational data and is not part of configuration
  backups.

Use a database restore only when the new schema itself must be removed. The trigger additions do not
require a restore for an image-only rollback.

## Roll back the application image

1. Identify the last known-good tag and confirm it predates any migration you need to undo. A tag that
   predates the current schema is still safe because migrations are additive.
2. Roll the API, worker, and scheduler deployments to that tag. In Helm:

   ```bash
   helm upgrade gasbyte deploy/helm/gasbyte --reuse-values --set image.tag=<previous-tag>
   ```

   With Compose, set the image tag in `deploy/compose/docker-compose.yml` and run
   `docker compose up -d`.
3. Wait for `GET /api/ready` to return `200` on every API replica. Workers and the scheduler only need
   the metadata database.
4. Do not roll back the database to a pre-migration schema while the newer image's rows must be kept;
   see the restore path below.

## Roll back configuration and checkpoints

`gb admin export` writes configuration, secrets (encrypted), checkpoints, stream configuration,
quality checks, transform models, and offloaded state. Jobs, attempts, logs, and audit rows are not
included.

```bash
export DATABASE_URL=postgres://...
gb admin export --out backup.json
gb admin import backup.json
```

`gb admin import` replaces the workspace configuration with the bundle and preserves IDs, so
checkpoints and secrets keep matching. The bundle's secrets require the same `GASBYTE_SECRET_KEY` as
the exporting instance. Restart the API and worker afterwards to drop cached connections. Import runs
`migrate()` first, so importing an older bundle into a newer schema is safe; new tables are left empty.

## Roll back the schema

There is no supported down migration. Restore the metadata database to a point before the upgrade:

1. Stop API, worker, and scheduler processes.
2. Restore the database from the snapshot or point-in-time backup taken immediately before the
   upgrade. Use the database provider's mechanism; Gasbyte does not ship a schema downgrade command.
3. Deploy the image tag that matches the restored schema.
4. Start the API and confirm migrations report no pending work and `/api/ready` returns `200`.

If no pre-upgrade backup exists, the schema cannot be rolled back. Re-upgrade to the newest release
and fix forward; additive columns and tables left behind by an abandoned upgrade are harmless.

## Known limits

- Down migrations, in-place schema downgrades, and automatic backups before every upgrade are not
  implemented.
- Offloaded state blobs are included only when the backup runs with the same blob store configured.
- Audit history is intentionally excluded from configuration backups; it must be archived separately
  before a database restore if it must be retained.
- The rollback guard test checks shipped SQL for destructive statements. It cannot prove that a new
  column's semantics are backward compatible, so review schema-affecting releases before rolling back.
