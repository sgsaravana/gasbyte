import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import { Client } from "pg";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, destCount, fakeJob, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { applyPendingSchema, evaluateCatalog } from "../../src/runtime/schema.ts";
import { createConnectionFromSelection, discoverSource } from "../../src/runtime/connections.ts";
import { createDestination, updateConnectionSettings, updateStreamSchema } from "../../src/db/repo.ts";
import { enqueueJob } from "../../src/db/queue.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import { runSchedulerOnce } from "../../src/scheduler/scheduler.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { deleteLogsBefore } from "../../src/db/repo.ts";
import { createTrigger, deleteTrigger, emitEvent } from "../../src/db/event-repo.ts";
import { dispatchDueDeliveries } from "../../src/runtime/event-dispatcher.ts";
import { runSync } from "../../src/runtime/engine.ts";

let env: TestEnv;
let api: FastifyInstance;
const adminToken = "admin-test-token";

async function connect(
  name: string,
  stream: string,
  options: {
    schemaPolicy?: "propagate_fields" | "propagate_all" | "manual" | "pause";
    schedule?: unknown;
    cursor?: string | null;
    columnRenames?: Record<string, string>;
  } = {},
): Promise<{ bundle: ConnectionBundle; schema: string }> {
  const schema = `dest_${name.replaceAll("-", "_")}`;
  const destination = await createDestination(env.db, env.workspace.id, {
    connector: "destination-postgres",
    name: `dw-${name}`,
    config: { url: env.url, schema },
  });
  const location = stream.includes(".") ? stream.split(".") : ["src", stream];
  const bundle = await createConnectionFromSelection({ db: env.db, secretBox: env.secretBox }, env.workspace.id, {
    name,
    source: "prod-db",
    destination: destination.id,
    streams: [
      {
        namespace: location[0]!,
        stream: location[1]!,
        read: "incremental",
        write: "append_deduped",
        cursor: options.cursor === undefined ? "updated_at" : options.cursor,
        primaryKeys: ["id"],
        ...(options.columnRenames ? { columnRenames: options.columnRenames } : {}),
      },
    ],
    ...(options.schemaPolicy ? { schemaPolicy: options.schemaPolicy } : {}),
    ...(options.schedule ? { schedule: options.schedule } : {}),
  });
  return { bundle, schema };
}

describe("phase 2: scheduler, RBAC, schema policy, alerts", () => {
  beforeAll(async () => {
    env = await startEnv();
    await createPgEndpoints(env);
    await env.db.query("create table src.drift (id bigint generated always as identity primary key, name text, updated_at timestamptz not null default now())");
    await env.db.query("insert into src.drift (name) select 'drift-' || g from generate_series(1, 5) g");
    api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: adminToken,
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  afterAll(async () => {
    await api?.close();
    await env?.stop();
  });

  it("rm -rf scheduler: initializes, fires due runs, skips missed ones", async () => {
    const { bundle } = await connect("sched", "src.drift", { schedule: { type: "interval", minutes: 5 } });
    // Arm manually null to exercise initialization.
    await env.db.query("update connections set next_run_at = null where id = $1", [bundle.connection.id]);
    const first = await runSchedulerOnce(env.db, { now: new Date() });
    expect(first.initialized).toBeGreaterThanOrEqual(1);

    await env.db.query("update connections set next_run_at = now() - interval '10 seconds' where id = $1", [
      bundle.connection.id,
    ]);
    const due = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(due.enqueued).toBeGreaterThanOrEqual(1);

    const queued = await env.db.query("select status from jobs where connection_id = $1", [bundle.connection.id]);
    expect(queued.rows.length).toBe(1);
    expect(queued.rows[0]!.status).toBe("pending");

    await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });

    await env.db.query("update connections set next_run_at = now() - interval '2 hours' where id = $1", [
      bundle.connection.id,
    ]);
    const missed = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(missed.skippedMissed).toBeGreaterThanOrEqual(1);

    const again = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(again.enqueued).toBe(0);
  }, 120_000);

  it("fails scheduler leadership over when the lock holder exits", async () => {
    const { bundle } = await connect("sched-failover", "src.drift", { schedule: { type: "interval", minutes: 5 } });
    await env.db.query("update connections set next_run_at = now() - interval '10 seconds' where id = $1", [
      bundle.connection.id,
    ]);

    const locker = new Client({ connectionString: env.url });
    await locker.connect();
    try {
      await locker.query("select pg_advisory_lock(hashtext('gasbyte.scheduler'))");
      const blocked = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
      expect(blocked.due).toBe(0);
      expect(blocked.enqueued).toBe(0);
    } finally {
      await locker.query("select pg_advisory_unlock(hashtext('gasbyte.scheduler'))").catch(() => undefined);
      await locker.end();
    }

    const pass = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(pass.enqueued).toBeGreaterThanOrEqual(1);
  }, 120_000);

  it("enforces viewer/editor/admin roles", async () => {
    const viewer = await api.inject({
      method: "POST",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { name: "viewer", role: "viewer" },
    });
    expect(viewer.statusCode).toBe(201);
    const viewerToken = (JSON.parse(viewer.body) as { token: string }).token;

    const editor = await api.inject({
      method: "POST",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { name: "editor", role: "editor" },
    });
    const editorToken = (JSON.parse(editor.body) as { token: string }).token;

    const read = await api.inject({
      method: "GET",
      url: "/api/connections",
      headers: { authorization: `Bearer ${viewerToken}` },
    });
    expect(read.statusCode).toBe(200);

    const forbiddenSync = await api.inject({
      method: "POST",
      url: "/api/connections/sched/sync",
      headers: { authorization: `Bearer ${viewerToken}` },
    });
    expect(forbiddenSync.statusCode).toBe(403);

    const editorSync = await api.inject({
      method: "POST",
      url: "/api/connections/sched/sync",
      headers: { authorization: `Bearer ${editorToken}` },
    });
    expect([200, 202]).toContain(editorSync.statusCode);

    const editorTokens = await api.inject({
      method: "GET",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${editorToken}` },
    });
    expect(editorTokens.statusCode).toBe(403);

    const list = await api.inject({
      method: "GET",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${adminToken}` },
    });
    expect(list.statusCode).toBe(200);
    expect(list.body).not.toContain(viewerToken);

    const viewerSecret = await api.inject({
      method: "POST",
      url: "/api/secrets",
      headers: { authorization: `Bearer ${viewerToken}` },
      payload: { name: "nope", value: "x" },
    });
    expect(viewerSecret.statusCode).toBe(403);
  }, 120_000);

  it("manual policy holds drift for approval and blocks the sync", async () => {
    const { bundle, schema } = await connect("manual-drift", "src.drift");
    const initial = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(initial.status).toBe("succeeded");

    await env.db.query("alter table src.drift add column note text");
    const refreshed = await discoverSource({ db: env.db, secretBox: env.secretBox }, env.workspace.id, bundle.source.id);
    const evaluation = await evaluateCatalog({ db: env.db }, bundle, refreshed.catalog);
    expect(evaluation.status).toBe("pending");
    const pending = await env.db.query<{ pending_catalog: unknown }>(
      "select pending_catalog from connections where id = $1",
      [bundle.connection.id],
    );
    expect(pending.rows[0]!.pending_catalog).not.toBeNull();

    // Force the pre-sync check path.
    await env.db.query("update connections set last_schema_check_at = now() - interval '2 days' where id = $1", [
      bundle.connection.id,
    ]);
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
    expect(applied.bundle.streams[0]!.schema.properties?.note).toBeDefined();

    const after = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(after.status).toBe("succeeded");
    const column = await env.db.query(
      `select 1 from information_schema.columns where table_schema = $1 and table_name = 'drift' and column_name = 'note'`,
      [schema],
    );
    expect(column.rows.length).toBe(1);
  }, 120_000);

  it("propagate_fields applies additive drift automatically", async () => {
    const { bundle, schema } = await connect("auto-drift", "src.drift", { schemaPolicy: "propagate_fields" });
    await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    await env.db.query("alter table src.drift add column flag text");
    const refreshed = await discoverSource({ db: env.db, secretBox: env.secretBox }, env.workspace.id, bundle.source.id);
    const evaluation = await evaluateCatalog({ db: env.db }, bundle, refreshed.catalog);
    expect(evaluation.status).toBe("applied");
    const pending = await env.db.query<{ pending_catalog: unknown }>(
      "select pending_catalog from connections where id = $1",
      [bundle.connection.id],
    );
    expect(pending.rows[0]!.pending_catalog).toBeNull();

    const after = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(after.status).toBe("succeeded");
    const column = await env.db.query(
      `select 1 from information_schema.columns where table_schema = $1 and table_name = 'drift' and column_name = 'flag'`,
      [schema],
    );
    expect(column.rows.length).toBe(1);
  }, 120_000);

  it("pauses on a breaking change (cursor removed)", async () => {
    await env.db.query(`create table src.breaking_drift (
      id integer primary key,
      name text,
      updated_at timestamptz not null default now()
    )`);
    const { bundle } = await connect("breaking-drift", "src.breaking_drift");
    await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    await env.db.query("alter table src.breaking_drift drop column updated_at");
    const refreshed = await discoverSource({ db: env.db, secretBox: env.secretBox }, env.workspace.id, bundle.source.id);
    const evaluation = await evaluateCatalog({ db: env.db }, bundle, refreshed.catalog);
    expect(evaluation.status).toBe("paused");
    const row = await env.db.query<{ status: string }>("select status from connections where id = $1", [
      bundle.connection.id,
    ]);
    expect(row.rows[0]!.status).toBe("paused");
  }, 120_000);

  it("delivers webhook alerts", async () => {
    const received: Array<Record<string, unknown>> = [];
    const server = Bun.serve({
      port: 0,
      async fetch(request) {
        received.push(await request.json());
        return new Response("ok");
      },
    });
    try {
      const channel = await createTrigger(env.db, env.workspace.id, {
        name: "test-hook",
        url: `http://127.0.0.1:${server.port}/hook`,
        events: ["job_failed"],
        payload_format: "legacy_alert",
        allow_private_network: true,
        enabled: true,
      });
      const emitted = await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        data: { job: { id: "job-1" } },
      });
      expect(emitted).toBe(1);
      const dispatched = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
      expect(dispatched.delivered).toBe(1);
      expect(received.length).toBe(1);
      expect(received[0]?.event).toBe("job_failed");
      await deleteTrigger(env.db, env.workspace.id, channel.id);
    } finally {
      server.stop(true);
    }
  }, 60_000);

  it("prunes old job logs", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, (await connect("log-retention", "src.drift")).bundle.connection.id);
    await env.db.query(
      "insert into job_logs (job_id, attempt, ts, level, message) values ($1, 1, now() - interval '10 days', 'INFO', 'old')",
      [job.id],
    );
    const deleted = await deleteLogsBefore(env.db, 1);
    expect(deleted).toBeGreaterThanOrEqual(1);
    const remaining = await env.db.query("select 1 from job_logs where job_id = $1", [job.id]);
    expect(remaining.rows.length).toBe(0);
  }, 60_000);

  it("updates connection scheduling and stream configuration via API", async () => {
    const patch = await api.inject({
      method: "PATCH",
      url: "/api/connections/manual-drift",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { schedule: { type: "cron", expression: "*/15 * * * *", timezone: "UTC" }, schemaPolicy: "propagate_fields" },
    });
    expect(patch.statusCode).toBe(200);
    const connection = JSON.parse(patch.body).connection as { next_run_at: string; schema_policy: string };
    expect(connection.schema_policy).toBe("propagate_fields");
    expect(connection.next_run_at).not.toBeNull();

    const stream = await api.inject({
      method: "PATCH",
      url: "/api/connections/manual-drift/streams/src/drift",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { selectedFields: ["id", "name", "updated_at", "note"] },
    });
    expect(stream.statusCode).toBe(200);
    expect((JSON.parse(stream.body).stream as { selected_fields: string[] }).selected_fields).toContain("note");

    const tooFew = await api.inject({
      method: "PATCH",
      url: "/api/connections/manual-drift/streams/src/drift",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { selectedFields: ["name"] },
    });
    expect(tooFew.statusCode).toBe(400);

    const renamed = await api.inject({
      method: "PATCH",
      url: "/api/connections/manual-drift/streams/src/drift",
      headers: { authorization: `Bearer ${adminToken}` },
      payload: { columnRenames: { id: "user_id", name: "display_name" } },
    });
    expect(renamed.statusCode).toBe(200);
    expect((JSON.parse(renamed.body).stream as { column_renames: Record<string, string> }).column_renames).toEqual({
      id: "user_id",
      name: "display_name",
    });

    for (const columnRenames of [{ id: "name" }, { name: "_meta" }, { missing: "other" }]) {
      const rejected = await api.inject({
        method: "PATCH",
        url: "/api/connections/manual-drift/streams/src/drift",
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { columnRenames },
      });
      expect(rejected.statusCode).toBe(400);
    }
  }, 60_000);

  it("writes renamed columns and primary keys to the destination", async () => {
    await env.db.query("drop table if exists src.rename_drift");
    await env.db.query(`create table src.rename_drift (
      id bigint generated always as identity primary key,
      full_name text,
      updated_at timestamptz not null default now()
    )`);
    await env.db.query("insert into src.rename_drift (full_name) values ('alpha'), ('beta')");
    const { bundle, schema } = await connect("rename-drift", "src.rename_drift", {
      columnRenames: { id: "user_id", full_name: "name" },
    });

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");

    const rows = await env.db.query<{ user_id: string; name: string }>(
      `select user_id::text, name from ${schema}.rename_drift order by user_id`,
    );
    expect(rows.rows.map((row) => row.name)).toEqual(["alpha", "beta"]);
    const columns = await env.db.query<{ column_name: string }>(
      `select column_name from information_schema.columns
       where table_schema = $1 and table_name = 'rename_drift'`,
      [schema],
    );
    const names = columns.rows.map((row) => row.column_name);
    expect(names).toContain("user_id");
    expect(names).toContain("name");
    expect(names).not.toContain("id");
    expect(names).not.toContain("full_name");
  }, 120_000);
});
