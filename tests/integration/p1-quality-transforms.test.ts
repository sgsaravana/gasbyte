import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, fakeJob, startEnv, tableExists } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { runTransforms } from "../../src/runtime/transforms.ts";
import { runQualityChecks } from "../../src/runtime/quality.ts";
import { CancelledError } from "../../src/core/errors.ts";
import { createDestination, createSource } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import { createQualityCheck } from "../../src/db/quality-repo.ts";
import { createTransformModel } from "../../src/db/transform-repo.ts";

let env: TestEnv;
let sourceId: string;
let qualityBundle: ConnectionBundle;

async function waitFor(check: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (await check()) return;
    await Bun.sleep(10);
  }
  throw new Error("timed out waiting for condition");
}

async function persistJob(
  connectionId: string,
  streams: Array<{ namespace: string; stream: string }> | null = null,
) {
  const job = fakeJob(connectionId, env.workspace.id);
  await env.db.query(
    `insert into jobs (id, workspace_id, connection_id, trigger, status, attempts, max_attempts, priority, streams)
     values ($1, $2, $3, 'manual', 'pending', 1, $4, $5, $6::jsonb)`,
    [
      job.id,
      job.workspace_id,
      job.connection_id,
      job.max_attempts,
      job.priority,
      streams ? JSON.stringify(streams) : null,
    ],
  );
  return { ...job, streams };
}

describe("P1 quality and transforms", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;

    await env.db.query(`create table src.quality_items (
      id integer primary key,
      amount numeric(12,2),
      updated_at timestamptz not null default now()
    )`);
    await env.db.query(`insert into src.quality_items (id, amount, updated_at) values
      (1, 10.00, now() - interval '3 hours'),
      (2, 10.00, now() - interval '2 hours'),
      (3, null, now() - interval '1 hour')`);
    await env.db.query(`create table src.quality_other (
      id integer primary key,
      label text,
      updated_at timestamptz not null default now()
    )`);
    await env.db.query("insert into src.quality_other (id, label) values (1, 'other')");
    await env.db.query(`create table src.s3_items (
      id integer primary key,
      name text,
      updated_at timestamptz not null default now()
    )`);
    await env.db.query("insert into src.s3_items (id, name) values (1, 'one'), (2, 'two')");
    await env.db.query("create schema if not exists src2");
    await env.db.query(`create table src2.items (
      id integer primary key,
      name text,
      updated_at timestamptz not null default now()
    )`);
    await env.db.query("insert into src2.items (id, name) values (1, 'src2')");
    await env.db.query("insert into src.items (name, amount, updated_at) values ('src-one', 1.00, now())");

    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "dw-p1-quality",
      config: { url: env.url, schema: "quality_dest" },
    });
    qualityBundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "p1-quality",
        source: sourceId,
        destination: destination.id,
        streams: [
          {
            namespace: "src",
            stream: "quality_items",
            read: "incremental",
            write: "append_deduped",
            cursor: "updated_at",
            primaryKeys: ["id"],
            columnRenames: { amount: "total_amount" },
          },
          {
            namespace: "src",
            stream: "quality_other",
            read: "incremental",
            write: "append_deduped",
            cursor: "updated_at",
            primaryKeys: ["id"],
          },
        ],
      },
    );
    const connectionId = qualityBundle.connection.id;
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "quality_items",
      name: "amount-not-null",
      kind: "null_fraction",
      columnName: "amount",
      config: { max_fraction: 0 },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "quality_items",
      name: "amount-duplicate",
      kind: "duplicate_count",
      columnName: "amount",
      config: { max_duplicates: 0, columns: ["amount"] },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "quality_items",
      name: "items-count",
      kind: "row_count",
      columnName: null,
      config: { min: 1 },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "quality_other",
      name: "other-guard",
      kind: "row_count",
      columnName: null,
      config: { min: 100 },
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "marker_mart",
      sql: "create table if not exists quality_dest.marker_mart as select 1 as id",
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "items_mart",
      sql: "create table if not exists quality_dest.items_mart as select id from quality_dest.quality_items",
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "joined_mart",
      sql: "create table if not exists quality_dest.joined_mart as select i.id as item_id, o.label from quality_dest.quality_items i join quality_dest.quality_other o on true",
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "dependent_mart",
      dependsOn: ["joined_mart"],
      sql: "create table if not exists quality_dest.dependent_mart as select item_id from quality_dest.joined_mart",
    });
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("runs dependency-eligible transforms on partial selection and runs quality only for selected renamed streams", async () => {
    await createTransformModel(env.db, env.workspace.id, qualityBundle.connection.id, {
      name: "unresolved_mart",
      sql: "select * from quality_dest.missing_source",
    });
    const logs: Array<{ level: string; message: string }> = [];
    const partialJob = await persistJob(qualityBundle.connection.id, [
      { namespace: "src", stream: "quality_items" },
    ]);
    const result = await runSync(
      {
        db: env.db,
        secretBox: env.secretBox,
        batchSize: 100,
        logger: (level, message) => logs.push({ level, message }),
      },
      partialJob,
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(result.transformations?.models).toBe(5);
    expect(result.transformations?.succeeded).toBe(2);
    expect(result.transformations?.failed).toBe(0);
    expect(result.transformations?.skipped).toBe(3);
    expect(result.transformations?.run?.status).toBe("partial");
    const partialResults = result.transformations?.run?.results ?? [];
    expect(partialResults.find((entry) => entry.name === "marker_mart")).toMatchObject({
      status: "succeeded",
    });
    expect(partialResults.find((entry) => entry.name === "items_mart")).toMatchObject({
      status: "succeeded",
    });
    expect(partialResults.find((entry) => entry.name === "joined_mart")).toMatchObject({
      status: "skipped",
    });
    expect(partialResults.find((entry) => entry.name === "joined_mart")?.error).toContain(
      'requires unselected stream "src.quality_other"',
    );
    expect(partialResults.find((entry) => entry.name === "dependent_mart")).toMatchObject({
      status: "skipped",
      error: 'dependency "joined_mart" skipped',
    });
    expect(partialResults.find((entry) => entry.name === "unresolved_mart")).toMatchObject({
      status: "skipped",
    });
    expect(partialResults.find((entry) => entry.name === "unresolved_mart")?.error).toContain(
      'references table "quality_dest.missing_source"',
    );
    expect(
      logs.some(
        (entry) =>
          entry.level === "WARN" &&
          entry.message.includes('requires unselected stream "src.quality_other"'),
      ),
    ).toBe(true);
    expect(
      logs.some((entry) => entry.level === "WARN" && entry.message.includes("post-load SQL transforms skipped")),
    ).toBe(false);
    expect(await tableExists(env, "quality_dest", "marker_mart")).toBe(true);
    expect(await tableExists(env, "quality_dest", "items_mart")).toBe(true);
    expect(await tableExists(env, "quality_dest", "joined_mart")).toBe(false);
    expect(await tableExists(env, "quality_dest", "dependent_mart")).toBe(false);
    await env.db.query(
      "delete from transform_models where connection_id = $1 and name = 'unresolved_mart'",
      [qualityBundle.connection.id],
    );

    expect(result.quality?.checks).toBe(3);
    expect(result.quality?.passed).toBe(1);
    expect(result.quality?.failed).toBe(2);
    expect(result.quality?.errors).toBe(0);

    const rows = await env.db.query<{
      name: string;
      status: string;
      observed: number | null;
      sample: unknown;
      message: string | null;
    }>(
      `select q.name, r.status, r.observed, r.sample, r.message
       from quality_results r
       join quality_checks q on q.id = r.check_id
       where q.connection_id = $1
       order by q.name`,
      [qualityBundle.connection.id],
    );
    expect(rows.rows.map((row) => row.name)).toEqual(["amount-duplicate", "amount-not-null", "items-count"]);
    const duplicate = rows.rows.find((row) => row.name === "amount-duplicate");
    const notNull = rows.rows.find((row) => row.name === "amount-not-null");
    const count = rows.rows.find((row) => row.name === "items-count");
    expect(duplicate?.status).toBe("failed");
    expect(Number(duplicate?.observed)).toBe(1);
    expect(duplicate?.message).not.toContain("does not exist");
    expect(notNull?.status).toBe("failed");
    expect(Number(notNull?.observed)).toBeCloseTo(1 / 3, 5);
    expect(JSON.stringify(notNull?.sample)).toContain("total_amount");
    expect(count?.status).toBe("passed");

    const fullJob = await persistJob(qualityBundle.connection.id);
    const full = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 100 },
      fullJob,
      new AbortController().signal,
    );
    expect(full.status).toBe("succeeded");
    expect(full.transformations?.models).toBe(4);
    expect(full.transformations?.succeeded).toBe(4);
    expect(await tableExists(env, "quality_dest", "marker_mart")).toBe(true);
    expect(await tableExists(env, "quality_dest", "joined_mart")).toBe(true);
    expect(await tableExists(env, "quality_dest", "dependent_mart")).toBe(true);
  }, 120_000);

  it("skips all ineligible models on a partial scope without opening the destination", async () => {
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "p1-partial-all-skipped",
        source: sourceId,
        destination: qualityBundle.connection.destination_id,
        streams: [
          {
            namespace: "src",
            stream: "quality_items",
            read: "full_refresh",
            write: "append",
          },
        ],
      },
    );
    await createTransformModel(env.db, env.workspace.id, bundle.connection.id, {
      name: "only_stream_mart",
      sql: "create table if not exists quality_dest.only_stream_mart as select id from quality_dest.quality_items",
    });
    const logs: Array<{ level: string; message: string }> = [];
    const summary = await runTransforms(
      { db: env.db },
      {
        workspaceId: env.workspace.id,
        connectionId: bundle.connection.id,
        jobId: null,
        destinationConnector: "destination-postgres",
        destinationConfig: { url: "postgres://127.0.0.1:1/unreachable", schema: "quality_dest" },
        streamScope: {
          allStreams: [{ namespace: "src", stream: "quality_items" }],
          freshStreams: [],
        },
        log: (level, message) => logs.push({ level, message }),
      },
    );
    expect(summary.models).toBe(1);
    expect(summary.succeeded).toBe(0);
    expect(summary.failed).toBe(0);
    expect(summary.skipped).toBe(1);
    expect(summary.run?.status).toBe("partial");
    expect(summary.run?.results[0]).toMatchObject({
      name: "only_stream_mart",
      status: "skipped",
    });
    expect(summary.run?.results[0]?.error).toContain('requires unselected stream "src.quality_items"');
    expect(logs.some((entry) => entry.message.includes('requires unselected stream "src.quality_items"'))).toBe(
      true,
    );
  }, 30_000);

  it("stops an in-flight transform promptly when aborted", async () => {
    await createTransformModel(env.db, env.workspace.id, qualityBundle.connection.id, {
      name: "sleepy_transform",
      sql: "select pg_sleep(30)",
    });
    const controller = new AbortController();
    const running = runTransforms(
      { db: env.db },
      {
        workspaceId: env.workspace.id,
        connectionId: qualityBundle.connection.id,
        jobId: null,
        destinationConnector: "destination-postgres",
        destinationConfig: { url: env.url, schema: "quality_dest" },
        signal: controller.signal,
      },
    );
    try {
      await waitFor(async () => {
        const active = await env.db.query<{ n: string }>(
          `select count(*)::text as n from pg_stat_activity
           where application_name = 'gasbyte-connector'
             and state = 'active'
             and query ilike '%pg_sleep%'`,
        );
        return Number(active.rows[0]?.n ?? 0) > 0;
      });
      const abortedAt = Date.now();
      controller.abort();
      await expect(running).rejects.toThrow(CancelledError);
      expect(Date.now() - abortedAt).toBeLessThan(5_000);
    } finally {
      controller.abort();
      await running.catch(() => undefined);
    }
  }, 30_000);

  it("stops an in-flight quality check promptly when aborted", async () => {
    const blocker = new Client({ connectionString: env.url });
    await blocker.connect();
    const controller = new AbortController();
    try {
      await blocker.query("begin");
      await blocker.query("lock table quality_dest.quality_items in access exclusive mode");
      const running = runQualityChecks(
        { db: env.db },
        {
          workspaceId: env.workspace.id,
          connectionId: qualityBundle.connection.id,
          jobId: null,
          destinationConnector: "destination-postgres",
          destinationConfig: { url: env.url, schema: "quality_dest" },
          streams: [
            {
              namespace: "src",
              stream: "quality_items",
              columnRenames: { amount: "total_amount" },
            },
          ],
          signal: controller.signal,
        },
      );
      try {
        await waitFor(async () => {
          const active = await env.db.query<{ n: string }>(
            `select count(*)::text as n from pg_stat_activity
             where application_name = 'gasbyte-connector'
               and state = 'active'
               and query ilike '%quality_items%'`,
          );
          return Number(active.rows[0]?.n ?? 0) > 0;
        });
        const abortedAt = Date.now();
        controller.abort();
        await expect(running).rejects.toThrow(CancelledError);
        expect(Date.now() - abortedAt).toBeLessThan(5_000);
      } finally {
        controller.abort();
        await running.catch(() => undefined);
      }
    } finally {
      await blocker.query("rollback").catch(() => undefined);
      await blocker.end().catch(() => undefined);
    }
  }, 30_000);

  it("rejects two selected streams that resolve to the same destination target before writing", async () => {
    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-postgres",
      name: "p1-collision-source",
      config: { url: env.url, schemas: ["src", "src2"], batch_size: 100 },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "dw-p1-collision",
      config: { url: env.url, schema: "collision_dest" },
    });
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "p1-collision",
        source: source.id,
        destination: destination.id,
        streams: [
          { namespace: "src", stream: "items", read: "full_refresh", write: "overwrite" },
          { namespace: "src2", stream: "items", read: "full_refresh", write: "overwrite" },
        ],
      },
    );
    const failed = await runSync(
      { db: env.db, secretBox: env.secretBox },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(failed.status).toBe("failed");
    expect(failed.errorClass).toBe("config");
    expect(failed.message).toContain("src.items");
    expect(failed.message).toContain("src2.items");
    expect(failed.message).toContain("collision_dest.items");
    expect(await tableExists(env, "collision_dest", "items")).toBe(false);
  }, 120_000);

  it("warns and skips transforms and quality for unsupported destinations", async () => {
    const server = Bun.serve({
      port: 0,
      async fetch(request) {
        if (request.method === "PUT") await request.arrayBuffer();
        return new Response(null, { status: 200 });
      },
    });
    try {
      const destination = await createDestination(env.db, env.workspace.id, {
        connector: "destination-s3",
        name: "dw-p1-s3",
        config: {
          bucket: "test-bucket",
          prefix: "p1",
          endpoint: `http://127.0.0.1:${server.port}`,
          force_path_style: true,
          region: "us-east-1",
          access_key_id: "test",
          secret_access_key: "test",
        },
      });
      const bundle = await createConnectionFromSelection(
        { db: env.db, secretBox: env.secretBox },
        env.workspace.id,
        {
          name: "p1-s3",
          source: sourceId,
          destination: destination.id,
          streams: [{ namespace: "src", stream: "s3_items", read: "full_refresh", write: "append" }],
        },
      );
      await createTransformModel(env.db, env.workspace.id, bundle.connection.id, {
        name: "s3_marker",
        sql: "select 1",
      });
      await createQualityCheck(env.db, env.workspace.id, bundle.connection.id, {
        namespace: "src",
        stream: "s3_items",
        name: "s3-count",
        kind: "row_count",
        columnName: null,
        config: { min: 1 },
      });

      const logs: Array<{ level: string; message: string }> = [];
      const result = await runSync(
        {
          db: env.db,
          secretBox: env.secretBox,
          logger: (level, message) => logs.push({ level, message }),
        },
        fakeJob(bundle.connection.id, env.workspace.id),
        new AbortController().signal,
      );
      expect(result.status).toBe("succeeded");
      expect(result.records).toBe(2);
      expect(result.transformations).toBeUndefined();
      expect(result.quality).toBeUndefined();
      expect(
        logs.some(
          (entry) =>
            entry.level === "WARN" &&
            /transforms skipped/i.test(entry.message) &&
            entry.message.includes("destination-s3"),
        ),
      ).toBe(true);
      expect(
        logs.some(
          (entry) =>
            entry.level === "WARN" &&
            /quality checks skipped/i.test(entry.message) &&
            entry.message.includes("destination-s3"),
        ),
      ).toBe(true);

      const runs = await env.db.query(
        "select 1 from transform_runs where connection_id = $1",
        [bundle.connection.id],
      );
      expect(runs.rows).toHaveLength(0);
      const results = await env.db.query(
        `select 1 from quality_results r
         join quality_checks q on q.id = r.check_id
         where q.connection_id = $1`,
        [bundle.connection.id],
      );
      expect(results.rows).toHaveLength(0);
    } finally {
      server.stop(true);
    }
  }, 120_000);
});
