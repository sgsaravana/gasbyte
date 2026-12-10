import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { copyFileSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { Db } from "../../src/db/client.ts";
import { migrate } from "../../src/db/migrate.ts";
import { startBareEnv, type BareTestEnv } from "../helpers/env.ts";

const MIGRATIONS_DIR = fileURLToPath(new URL("../../src/db/migrations/", import.meta.url));
const BASELINE_VERSION = 11;

const WORKSPACE_ID = "11111111-1111-1111-1111-111111111111";
const SOURCE_ID = "22222222-2222-2222-2222-222222222222";
const DESTINATION_ID = "33333333-3333-3333-3333-333333333333";
const CONNECTION_ID = "44444444-4444-4444-4444-444444444444";
const QUALITY_CHECK_ID = "55555555-5555-5555-5555-555555555555";
const TRANSFORM_MODEL_ID = "66666666-6666-6666-6666-666666666666";

function migrationFiles(dir: string): { version: number; file: string }[] {
  return readdirSync(dir)
    .filter((file) => /^\d+_.+\.sql$/.test(file))
    .map((file) => ({ version: Number.parseInt(file, 10), file }))
    .sort((a, b) => a.version - b.version);
}

/**
 * Explicit column lists keep the snapshot stable when future migrations add
 * columns. Values (including ids) must be byte-for-byte identical after upgrade.
 */
const SNAPSHOTS: Record<string, string> = {
  workspaces: `select id::text, name, created_at from workspaces order by id`,
  sources: `select id::text, workspace_id::text, connector, name, config, created_at, updated_at,
      last_checked_at, last_check_ok, last_check_message from sources order by id`,
  destinations: `select id::text, workspace_id::text, connector, name, config, created_at, updated_at,
      last_checked_at, last_check_ok, last_check_message from destinations order by id`,
  connections: `select id::text, workspace_id::text, source_id::text, destination_id::text, name, status,
      discovered_catalog, schema_hash, created_at, updated_at, schedule, schema_policy, auto_backfill,
      next_run_at, last_schema_check_at, pending_catalog, pending_diff from connections order by id`,
  stream_configs: `select connection_id::text, namespace, stream, selected, read_mode, write_mode,
      cursor_field, primary_keys, selected_fields, schema, is_resumable, updated_at, hashed_fields,
      delete_mode from stream_configs order by connection_id, namespace, stream`,
  states: `select connection_id::text, namespace, stream, version, data, blob_uri, updated_at
      from states order by connection_id, namespace, stream`,
  secrets: `select workspace_id::text, name, encrypted, kind, created_at
      from secrets order by workspace_id, name`,
  quality_checks: `select id::text, workspace_id::text, connection_id::text, namespace, stream, name, kind,
      column_name, config, enabled, created_at, updated_at from quality_checks order by id`,
  transform_models: `select id::text, workspace_id::text, connection_id::text, name, sql, depends_on,
      enabled, created_at, updated_at from transform_models order by id`,
};

type Snapshot = Record<string, Record<string, unknown>[]>;

async function takeSnapshot(db: Db): Promise<Snapshot> {
  const snapshot: Snapshot = {};
  for (const [table, sql] of Object.entries(SNAPSHOTS)) {
    snapshot[table] = (await db.query(sql)).rows;
  }
  return snapshot;
}

async function appliedVersions(db: Db): Promise<number[]> {
  const result = await db.query<{ version: number }>("select version from schema_migrations order by version");
  return result.rows.map((row) => row.version);
}

async function insertRepresentativeData(db: Db): Promise<void> {
  await db.query(`insert into workspaces (id, name) values ($1, $2)`, [WORKSPACE_ID, "upgrade-workspace"]);

  await db.query(
    `insert into sources (id, workspace_id, connector, name, config) values ($1, $2, $3, $4, $5::jsonb)`,
    [
      SOURCE_ID,
      WORKSPACE_ID,
      "source-postgres",
      "upgrade-source",
      JSON.stringify({ url: "postgres://user:pw@db.example:5432/app", schemas: ["public"], batch_size: 500 }),
    ],
  );
  await db.query(
    `insert into destinations (id, workspace_id, connector, name, config) values ($1, $2, $3, $4, $5::jsonb)`,
    [
      DESTINATION_ID,
      WORKSPACE_ID,
      "destination-postgres",
      "upgrade-destination",
      JSON.stringify({ url: "postgres://user:pw@warehouse.example:5432/dw", schema: "dest" }),
    ],
  );

  await db.query(
    `insert into audit_log (workspace_id, actor, action, object_type, object_id)
     values ($1, $2, $3, $4, $5), ($1, $6, $7, $8, $9)`,
    [
      WORKSPACE_ID,
      "alice@example.com",
      "source.create",
      "source",
      SOURCE_ID,
      "bob@example.com",
      "destination.create",
      "destination",
      DESTINATION_ID,
    ],
  );

  await db.query(
    `insert into connections (
       id, workspace_id, source_id, destination_id, name, status, discovered_catalog, schema_hash,
       schedule, schema_policy, auto_backfill, next_run_at, last_schema_check_at, pending_catalog, pending_diff
     ) values ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9::jsonb, $10, $11, $12, $13, $14::jsonb, $15::jsonb)`,
    [
      CONNECTION_ID,
      WORKSPACE_ID,
      SOURCE_ID,
      DESTINATION_ID,
      "upgrade-connection",
      "active",
      JSON.stringify({ streams: [{ namespace: "public", stream: "orders" }] }),
      "schema-hash-before-upgrade",
      JSON.stringify({ type: "interval", minutes: 15 }),
      "manual",
      true,
      "2026-06-01T00:00:00Z",
      "2026-01-01T00:00:00Z",
      JSON.stringify({ streams: [] }),
      JSON.stringify({ added: [], removed: [] }),
    ],
  );

  await db.query(
    `insert into stream_configs (
       connection_id, namespace, stream, selected, read_mode, write_mode, cursor_field, primary_keys,
       selected_fields, schema, is_resumable, hashed_fields, delete_mode
     ) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13)`,
    [
      CONNECTION_ID,
      "public",
      "orders",
      true,
      "incremental",
      "append_deduped",
      "updated_at",
      ["id"],
      ["id", "customer_email", "updated_at"],
      JSON.stringify({
        type: "object",
        properties: { id: { type: "integer" }, customer_email: { type: "string" }, updated_at: { type: "string" } },
      }),
      true,
      ["customer_email"],
      "soft",
    ],
  );

  await db.query(
    `insert into states (connection_id, namespace, stream, version, data, blob_uri)
     values ($1, $2, $3, $4, $5::jsonb, $6)`,
    [
      CONNECTION_ID,
      "public",
      "orders",
      7,
      JSON.stringify({ cursor: "2026-01-01T00:00:00.000Z", records: 4242, checksum: "abc123" }),
      null,
    ],
  );

  await db.query(
    `insert into secrets (workspace_id, name, encrypted, kind) values ($1, $2, $3::jsonb, $4)`,
    [
      WORKSPACE_ID,
      "warehouse-password",
      JSON.stringify({ ciphertext: "ciphertext-before-upgrade", nonce: "nonce-1", tag: "tag-1", keyId: "v1" }),
      "json",
    ],
  );

  await db.query(
    `insert into quality_checks (
       id, workspace_id, connection_id, namespace, stream, name, kind, column_name, config, enabled
     ) values ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10)`,
    [
      QUALITY_CHECK_ID,
      WORKSPACE_ID,
      CONNECTION_ID,
      "public",
      "orders",
      "orders_row_count",
      "row_count",
      null,
      JSON.stringify({ min: 100, max: 10_000_000 }),
      true,
    ],
  );

  await db.query(
    `insert into transform_models (
       id, workspace_id, connection_id, name, sql, depends_on, enabled
     ) values ($1, $2, $3, $4, $5, $6, $7)`,
    [
      TRANSFORM_MODEL_ID,
      WORKSPACE_ID,
      CONNECTION_ID,
      "orders_mart",
      "create table dest.orders_mart as select * from dest.orders",
      ["orders"],
      true,
    ],
  );
}

describe("migration upgrade path", () => {
  let env: BareTestEnv;
  let baselineDir: string;
  let beforeUpgrade: Snapshot;

  beforeAll(async () => {
    env = await startBareEnv();

    // Pin the baseline to the beta 12 schema: every migration <= 011. Future
    // migrations (012+) are deliberately excluded so the full run exercises them.
    baselineDir = mkdtempSync(join(tmpdir(), "gasbyte-migrations-"));
    const baselineFiles = migrationFiles(MIGRATIONS_DIR).filter(({ version }) => version <= BASELINE_VERSION);
    expect(baselineFiles.length).toBeGreaterThan(0);
    for (const { file } of baselineFiles) {
      copyFileSync(join(MIGRATIONS_DIR, file), join(baselineDir, file));
    }

    await migrate(env.db, baselineDir);
    expect(await appliedVersions(env.db)).toEqual(baselineFiles.map(({ version }) => version));

    await insertRepresentativeData(env.db);
    beforeUpgrade = await takeSnapshot(env.db);
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
    if (baselineDir) rmSync(baselineDir, { recursive: true, force: true });
  });

  it("applies post-baseline migrations without touching existing rows", async () => {
    const expectedVersions = migrationFiles(MIGRATIONS_DIR).map(({ version }) => version);

    const upgraded = await migrate(env.db);

    // Only migrations newer than the baseline may run, in numeric order.
    expect(upgraded).toEqual(expectedVersions.filter((version) => version > BASELINE_VERSION));
    expect(await appliedVersions(env.db)).toEqual(expectedVersions);

    // Every representative row and id survives unchanged.
    expect(await takeSnapshot(env.db)).toEqual(beforeUpgrade);

    const connection = await env.db.query<{ id: string; name: string; status: string }>(
      `select id::text, name, status from connections where id = $1`,
      [CONNECTION_ID],
    );
    expect(connection.rows).toEqual([{ id: CONNECTION_ID, name: "upgrade-connection", status: "active" }]);

    const source = await env.db.query<{ created_by: string | null }>(
      `select created_by from sources where id = $1`,
      [SOURCE_ID],
    );
    expect(source.rows).toEqual([{ created_by: "alice@example.com" }]);
    const destination = await env.db.query<{ created_by: string | null }>(
      `select created_by from destinations where id = $1`,
      [DESTINATION_ID],
    );
    expect(destination.rows).toEqual([{ created_by: "bob@example.com" }]);

    const state = await env.db.query<{ version: number; data: unknown }>(
      `select version, data from states where connection_id = $1 and namespace = $2 and stream = $3`,
      [CONNECTION_ID, "public", "orders"],
    );
    expect(state.rows).toEqual([
      { version: 7, data: { cursor: "2026-01-01T00:00:00.000Z", records: 4242, checksum: "abc123" } },
    ]);

    const secret = await env.db.query<{ created_at: Date; updated_at: Date; label: string }>(
      `select created_at, updated_at, label from secrets where workspace_id = $1 and name = $2`,
      [WORKSPACE_ID, "warehouse-password"],
    );
    expect(secret.rows[0]?.updated_at).toEqual(secret.rows[0]?.created_at);
    expect(secret.rows[0]?.label).toBe("warehouse-password");
  }, 120_000);

  it("is idempotent when the full migration set runs twice", async () => {
    const migrationsAfterUpgrade = await env.db.query(
      `select version, applied_at from schema_migrations order by version`,
    );

    const rerun = await migrate(env.db);

    expect(rerun).toEqual([]);
    const migrationsAfterRerun = await env.db.query(
      `select version, applied_at from schema_migrations order by version`,
    );
    expect(migrationsAfterRerun.rows).toEqual(migrationsAfterUpgrade.rows);

    const duplicates = await env.db.query<{ n: string }>(
      `select count(*)::text as n from (
         select version from schema_migrations group by version having count(*) > 1
       ) dupes`,
    );
    expect(duplicates.rows[0]?.n).toBe("0");
    expect(await takeSnapshot(env.db)).toEqual(beforeUpgrade);
  }, 120_000);
});
