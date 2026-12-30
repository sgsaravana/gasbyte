import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { runSchedulerOnce } from "../../src/scheduler/scheduler.ts";

let env: TestEnv;
let app: FastifyInstance;
let connectionId: string;
const token = "transform-scheduling-token";
const auth = { authorization: `Bearer ${token}` };

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

const TEST_TABLES = [
  "api_model",
  "base_model",
  "scheduled_model",
  "other_scheduled",
  "third_scheduled",
  "after_sync_model",
  "schedule_only_model",
  "depends_on_schedule_only",
  "bad_scheduled",
];

async function createModel(payload: Record<string, unknown>) {
  const response = await app.inject({
    method: "POST",
    url: `/api/connections/${connectionId}/transforms`,
    headers: auth,
    payload,
  });
  expect(response.statusCode).toBe(201);
  return json<{
    model: {
      id: string;
      name: string;
      schedule: { type: string; minutes?: number };
      run_after_sync: boolean;
      next_run_at: string | null;
    };
  }>(response).model;
}

describe("independent transform scheduling", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 5);
    app = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      logger: false,
      webRoot: "/nonexistent",
    });

    const source = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: { name: "sched-src", connector: "source-postgres", config: { url: env.url, schemas: ["src"] } },
    });
    expect(source.statusCode).toBe(201);
    const destination = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "sched-dw",
        connector: "destination-postgres",
        config: { url: env.url, schema: "sched_dest" },
      },
    });
    expect(destination.statusCode).toBe(201);
    const connection = await app.inject({
      method: "POST",
      url: "/api/connections",
      headers: auth,
      payload: {
        name: "sched-conn",
        source: "sched-src",
        destination: "sched-dw",
        streams: [
          {
            stream: "items",
            read: "incremental",
            write: "append_deduped",
            cursor: "updated_at",
            primaryKeys: ["id"],
          },
        ],
      },
    });
    expect(connection.statusCode).toBe(201);
    connectionId = json<{ connection: { id: string } }>(connection).connection.id;

    const sync = await app.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/sync`,
      headers: auth,
    });
    expect(sync.statusCode).toBe(202);
    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("succeeded");
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from transform_models where connection_id = $1", [connectionId]);
    await env.db.query("delete from transform_runs where connection_id = $1", [connectionId]);
    await env.db.query("delete from jobs where connection_id = $1", [connectionId]);
    await env.db.query("update connections set status = 'active' where id = $1", [connectionId]);
    for (const table of TEST_TABLES) {
      await env.db.query(`drop table if exists sched_dest.${table}`);
    }
  });

  afterAll(async () => {
    await app?.close();
    await env?.stop();
  });

  it("validates and persists model schedules and next-run timestamps", async () => {
    const created = await createModel({
      name: "api_model",
      sql: "create table if not exists sched_dest.api_model as select 1 as id",
      schedule: { type: "interval", minutes: 5 },
      runAfterSync: false,
    });
    expect(created.schedule).toEqual({ type: "interval", minutes: 5 });
    expect(created.run_after_sync).toBe(false);
    expect(created.next_run_at).not.toBeNull();

    const manual = await app.inject({
      method: "PATCH",
      url: `/api/transforms/${created.id}`,
      headers: auth,
      payload: { schedule: { type: "manual" } },
    });
    expect(manual.statusCode).toBe(200);
    expect(json<{ model: { schedule: { type: string }; next_run_at: string | null } }>(manual).model)
      .toMatchObject({ schedule: { type: "manual" }, next_run_at: null });

    const invalid = await app.inject({
      method: "PATCH",
      url: `/api/transforms/${created.id}`,
      headers: auth,
      payload: { schedule: { type: "cron", expression: "not a cron", timezone: "UTC" } },
    });
    expect(invalid.statusCode).toBe(400);

    const cron = await app.inject({
      method: "PATCH",
      url: `/api/transforms/${created.id}`,
      headers: auth,
      payload: { schedule: { type: "cron", expression: "*/5 * * * *", timezone: "UTC" } },
    });
    expect(cron.statusCode).toBe(200);
    const cronModel = json<{ model: { next_run_at: string | null } }>(cron).model;
    expect(cronModel.next_run_at).not.toBeNull();

    const disabled = await app.inject({
      method: "PATCH",
      url: `/api/transforms/${created.id}`,
      headers: auth,
      payload: { enabled: false },
    });
    expect(disabled.statusCode).toBe(200);
    expect(json<{ model: { next_run_at: string | null } }>(disabled).model.next_run_at).toBeNull();

    const reenabled = await app.inject({
      method: "PATCH",
      url: `/api/transforms/${created.id}`,
      headers: auth,
      payload: { enabled: true },
    });
    expect(reenabled.statusCode).toBe(200);
    expect(json<{ model: { next_run_at: string | null } }>(reenabled).model.next_run_at).not.toBeNull();
  });

  it("initializes schedules, merges due models into one transform job, and runs dependency closure", async () => {
    await createModel({
      name: "base_model",
      sql: "create table if not exists sched_dest.base_model as select id, name from sched_dest.items",
      schedule: { type: "manual" },
    });
    const scheduled = await createModel({
      name: "scheduled_model",
      dependsOn: ["base_model"],
      sql: "create table if not exists sched_dest.scheduled_model as select count(*)::int as n from sched_dest.base_model",
      schedule: { type: "interval", minutes: 5 },
      runAfterSync: false,
    });
    const other = await createModel({
      name: "other_scheduled",
      sql: "create table if not exists sched_dest.other_scheduled as select count(*)::int as n from sched_dest.items",
      schedule: { type: "interval", minutes: 5 },
      runAfterSync: false,
    });

    await env.db.query(
      "update transform_models set next_run_at = null where id = any($1::uuid[])",
      [[scheduled.id, other.id]],
    );
    const armed = await runSchedulerOnce(env.db, { now: new Date() });
    expect(armed.transformDue).toBeGreaterThanOrEqual(2);
    expect(armed.transformInitialized).toBeGreaterThanOrEqual(2);
    expect(armed.transformEnqueued).toBe(0);

    await env.db.query(
      "update transform_models set next_run_at = now() - interval '5 seconds' where id = any($1::uuid[])",
      [[scheduled.id, other.id]],
    );
    const due = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(due.transformDue).toBe(2);
    expect(due.transformEnqueued).toBe(1);

    const queued = await env.db.query<{
      id: string;
      kind: string;
      trigger: string;
      status: string;
      transform_targets: string[];
    }>(
      "select id, kind, trigger, status, transform_targets from jobs where connection_id = $1 order by created_at desc limit 1",
      [connectionId],
    );
    expect(queued.rows[0]).toMatchObject({
      kind: "transform",
      trigger: "schedule",
      status: "pending",
      transform_targets: ["other_scheduled", "scheduled_model"],
    });

    const third = await createModel({
      name: "third_scheduled",
      sql: "create table if not exists sched_dest.third_scheduled as select 1 as n",
      schedule: { type: "interval", minutes: 5 },
      runAfterSync: false,
    });
    await env.db.query("update transform_models set next_run_at = now() - interval '5 seconds' where id = $1", [
      third.id,
    ]);
    const merged = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(merged.transformEnqueued).toBe(0);
    const mergedJob = await env.db.query<{ transform_targets: string[] }>(
      "select transform_targets from jobs where connection_id = $1 and status = 'pending'",
      [connectionId],
    );
    expect(mergedJob.rows[0]?.transform_targets).toEqual([
      "other_scheduled",
      "scheduled_model",
      "third_scheduled",
    ]);

    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("succeeded");

    const run = await env.db.query<{
      trigger: string;
      status: string;
      results: Array<{ name: string; status: string }>;
    }>(
      "select trigger, status, results from transform_runs where connection_id = $1 order by started_at desc limit 1",
      [connectionId],
    );
    expect(run.rows[0]?.trigger).toBe("schedule");
    expect(run.rows[0]?.status).toBe("succeeded");
    expect(run.rows[0]?.results.map((result) => result.name).sort()).toEqual([
      "base_model",
      "other_scheduled",
      "scheduled_model",
      "third_scheduled",
    ]);
    expect(run.rows[0]?.results.every((result) => result.status === "succeeded")).toBe(true);

    const apiJobs = await app.inject({
      method: "GET",
      url: `/api/jobs?connection_id=${connectionId}`,
      headers: auth,
    });
    expect(apiJobs.statusCode).toBe(200);
    const jobList = json<{ jobs: Array<{ kind: string; transform_targets: string[] | null }> }>(apiJobs).jobs;
    expect(jobList[0]).toMatchObject({
      kind: "transform",
      transform_targets: ["other_scheduled", "scheduled_model", "third_scheduled"],
    });
    const scheduledRows = await env.db.query("select 1 from sched_dest.scheduled_model limit 1");
    expect(scheduledRows.rows.length).toBe(1);
  });

  it("skips late schedules with audit and ignores paused connections", async () => {
    const model = await createModel({
      name: "api_model",
      sql: "create table if not exists sched_dest.api_model as select 1 as id",
      schedule: { type: "interval", minutes: 5 },
    });
    await env.db.query("update transform_models set next_run_at = now() - interval '2 hours' where id = $1", [
      model.id,
    ]);
    const missed = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(missed.transformSkippedMissed).toBe(1);
    const auditRow = await env.db.query<{ action: string }>(
      "select action from audit_log where object_id = $1 and action = 'transform.schedule.missed'",
      [model.id],
    );
    expect(auditRow.rows.length).toBe(1);

    await env.db.query("update connections set status = 'paused' where id = $1", [connectionId]);
    await env.db.query("update transform_models set next_run_at = now() - interval '5 seconds' where id = $1", [
      model.id,
    ]);
    const paused = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(paused.transformDue).toBe(0);
    expect(paused.transformEnqueued).toBe(0);
  });

  it("filters post-sync models by runAfterSync and allows explicit run-now with dependencies", async () => {
    await createModel({
      name: "after_sync_model",
      sql: "create table if not exists sched_dest.after_sync_model as select id from sched_dest.items",
      runAfterSync: true,
    });
    await createModel({
      name: "schedule_only_model",
      sql: "create table if not exists sched_dest.schedule_only_model as select 1 as n",
      runAfterSync: false,
    });
    await createModel({
      name: "depends_on_schedule_only",
      dependsOn: ["schedule_only_model"],
      sql: "create table if not exists sched_dest.depends_on_schedule_only as select 1 as n",
      runAfterSync: true,
    });

    await seedItems(env, 2, 100);
    const sync = await app.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/sync`,
      headers: auth,
    });
    expect(sync.statusCode).toBe(202);
    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("succeeded");

    const run = await env.db.query<{
      trigger: string;
      status: string;
      results: Array<{ name: string; status: string; error?: string }>;
    }>(
      "select trigger, status, results from transform_runs where connection_id = $1 order by started_at desc limit 1",
      [connectionId],
    );
    expect(run.rows[0]?.trigger).toBe("sync");
    const results = run.rows[0]?.results ?? [];
    expect(results.find((entry) => entry.name === "after_sync_model")?.status).toBe("succeeded");
    expect(results.find((entry) => entry.name === "schedule_only_model")).toMatchObject({
      status: "skipped",
      error: "model is not configured to run after sync",
    });
    expect(results.find((entry) => entry.name === "depends_on_schedule_only")).toMatchObject({
      status: "skipped",
      error: 'dependency "schedule_only_model" skipped',
    });
    const skippedTable = await env.db.query(
      "select 1 from information_schema.tables where table_schema = 'sched_dest' and table_name = 'schedule_only_model'",
    );
    expect(skippedTable.rows.length).toBe(0);
    const scheduleOnly = await env.db.query<{ id: string }>(
      "select id from transform_models where connection_id = $1 and name = 'schedule_only_model'",
      [connectionId],
    );
    const runNow = await app.inject({
      method: "POST",
      url: `/api/transforms/${scheduleOnly.rows[0]!.id}/run`,
      headers: auth,
    });
    expect(runNow.statusCode).toBe(200);
    const runResult = json<{ succeeded: number; run: { trigger: string } }>(runNow);
    expect(runResult.succeeded).toBe(1);
    expect(runResult.run.trigger).toBe("manual");
    expect(
      (
        await env.db.query(
          "select 1 from information_schema.tables where table_schema = 'sched_dest' and table_name = 'schedule_only_model'",
        )
      ).rows.length,
    ).toBe(1);
  });

  it("fails a scheduled transform job without retrying when a model fails", async () => {
    const bad = await createModel({
      name: "bad_scheduled",
      sql: "select * from sched_dest.missing_table",
      schedule: { type: "interval", minutes: 5 },
    });
    await env.db.query("update transform_models set next_run_at = now() - interval '5 seconds' where id = $1", [
      bad.id,
    ]);
    const due = await runSchedulerOnce(env.db, { now: new Date(), graceSeconds: 300 });
    expect(due.transformEnqueued).toBe(1);
    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("failed");
    const job = await env.db.query<{ status: string; attempts: number; kind: string }>(
      "select status, attempts, kind from jobs where connection_id = $1 order by created_at desc limit 1",
      [connectionId],
    );
    expect(job.rows[0]).toMatchObject({ status: "failed", attempts: 1, kind: "transform" });
    const run = await env.db.query<{
      trigger: string;
      status: string;
      error_message: string;
      results: Array<{ name: string; status: string }>;
    }>(
      "select trigger, status, error_message, results from transform_runs where connection_id = $1 order by started_at desc limit 1",
      [connectionId],
    );
    expect(run.rows[0]?.trigger).toBe("schedule");
    expect(run.rows[0]?.status).toBe("failed");
    expect(run.rows[0]?.error_message).toContain("missing_table");
    expect(run.rows[0]?.results[0]).toMatchObject({ name: "bad_scheduled", status: "failed" });
  });
});
