import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, fakeJob, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection, refreshCatalog } from "../../src/runtime/connections.ts";
import { applyPendingSchema } from "../../src/runtime/schema.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { createDestination } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import type { JsonSchema } from "../../src/core/types.ts";

let env: TestEnv;
let sourceId: string;

async function connect(
  name: string,
  schemaPolicy?: "manual" | "propagate_fields" | "propagate_all" | "pause",
): Promise<{ bundle: ConnectionBundle; schema: string }> {
  const schema = `dest_${name.replaceAll("-", "_")}`;
  const destination = await createDestination(env.db, env.workspace.id, {
    connector: "destination-postgres",
    name: `dw-${name}`,
    config: { url: env.url, schema },
  });
  const bundle = await createConnectionFromSelection(
    { db: env.db, secretBox: env.secretBox },
    env.workspace.id,
    {
      name,
      source: sourceId,
      destination: destination.id,
      streams: [
        {
          namespace: "src",
          stream: "schema_drift",
          read: "incremental",
          write: "append_deduped",
          cursor: "updated_at",
          primaryKeys: ["id"],
        },
      ],
      ...(schemaPolicy ? { schemaPolicy } : {}),
    },
  );
  return { bundle, schema };
}

describe("P1 schema policy", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    await env.db.query(`create table src.schema_drift (
      id bigint generated always as identity primary key,
      name text not null,
      updated_at timestamptz not null default now()
    )`);
    await env.db.query(
      `insert into src.schema_drift (name) select 'drift-' || g from generate_series(1, 3) g`,
    );
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("manual refresh stores a pending evaluation without mutating catalog or stream schema", async () => {
    const { bundle, schema } = await connect("p1-manual");
    const initial = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(initial.status).toBe("succeeded");

    await env.db.query("alter table src.schema_drift add column note text");
    await env.db.query("update src.schema_drift set note = 'pending' where id = 1");

    const refreshed = await refreshCatalog(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      bundle.connection.id,
    );
    expect(refreshed.status).toBe("pending");
    expect(refreshed.schemaHash.length).toBeGreaterThan(0);
    expect(
      refreshed.diff.changes.some((change) => change.kind === "field_added" && change.field === "note"),
    ).toBe(true);

    const connection = await env.db.query<{
      discovered_catalog: { streams: Array<{ name: string; jsonSchema: JsonSchema }> } | null;
      pending_catalog: unknown;
      fresh: boolean;
    }>(
      `select discovered_catalog, pending_catalog,
         coalesce(last_schema_check_at > now() - interval '30 seconds', false) as fresh
       from connections where id = $1`,
      [bundle.connection.id],
    );
    const row = connection.rows[0]!;
    expect(row.pending_catalog).not.toBeNull();
    expect(row.fresh).toBe(true);
    const discoveredStream = row.discovered_catalog?.streams.find((stream) => stream.name === "schema_drift");
    expect(discoveredStream?.jsonSchema.properties?.note).toBeUndefined();

    const streamRow = await env.db.query<{ schema: JsonSchema }>(
      "select schema from stream_configs where connection_id = $1 and namespace = 'src' and stream = 'schema_drift'",
      [bundle.connection.id],
    );
    expect(streamRow.rows[0]?.schema.properties?.note).toBeUndefined();

    // A fresh last_schema_check_at must not bypass the pending schema block.
    const blocked = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(blocked.status).toBe("failed");
    expect(blocked.errorClass).toBe("schema");

    const applied = await applyPendingSchema(
      { db: env.db },
      env.workspace.id,
      bundle.connection.id,
      false,
    );
    expect(applied.evaluation.status).toBe("applied");
    expect(applied.bundle.streams[0]?.schema.properties?.note).toBeDefined();

    await env.db.query(
      `insert into src.schema_drift (name, updated_at, note)
       values ('after-apply', now() + interval '2 hours', 'applied-note')`,
    );
    const after = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(after.status).toBe("succeeded");
    const result = await env.db.query(`select note from ${schema}.schema_drift where note = 'applied-note'`);
    expect(result.rows.length).toBe(1);
  }, 120_000);

  it("blocks sync when pending_catalog exists even with a fresh schema check", async () => {
    const { bundle } = await connect("p1-pending-block");
    const initial = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(initial.status).toBe("succeeded");

    await env.db.query(
      `update connections
       set pending_catalog = discovered_catalog,
           pending_diff = '{"changes":[],"breaking":false}'::jsonb,
           last_schema_check_at = now()
       where id = $1`,
      [bundle.connection.id],
    );

    const blocked = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(blocked.status).toBe("failed");
    expect(blocked.errorClass).toBe("schema");
    expect(blocked.message).toContain("pending");
  }, 120_000);
});
