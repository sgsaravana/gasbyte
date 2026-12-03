import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { emitOpenLineage } from "../../src/runtime/lineage.ts";

let env: TestEnv;
let app: FastifyInstance;
const token = "phase6-token";
const auth = { authorization: `Bearer ${token}` };

function body<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

describe("Phase 6 add-ons", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 20, 0);
    await env.db.query("update src.items set amount = null where id = 1");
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
      payload: { name: "p6-src", connector: "source-postgres", config: { url: env.url, schemas: ["src"] } },
    });
    expect(source.statusCode).toBe(201);
    const destination = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "p6-dw",
        connector: "destination-postgres",
        config: { url: env.url, schema: "phase6_dest" },
      },
    });
    expect(destination.statusCode).toBe(201);
    const connection = await app.inject({
      method: "POST",
      url: "/api/connections",
      headers: auth,
      payload: {
        name: "p6-sync",
        source: "p6-src",
        destination: "p6-dw",
        streams: [
          { stream: "items", read: "incremental", write: "append_deduped", cursor: "updated_at", primaryKeys: ["id"] },
        ],
      },
    });
    expect(connection.statusCode).toBe(201);
  }, 120_000);

  afterAll(async () => {
    await app?.close();
    await env?.stop();
  });

  it("creates transforms, runs the DAG post-sync, and isolates failures", async () => {
    const models = [
      {
        name: "base_mart",
        sql: "create table if not exists phase6_dest.base_mart as select id, name, amount from phase6_dest.items where not _deleted",
      },
      {
        name: "agg_mart",
        dependsOn: ["base_mart"],
        sql: "create table if not exists phase6_dest.agg_mart as select count(*)::int as n from phase6_dest.base_mart",
      },
      {
        name: "bad_model",
        sql: "select * from phase6_dest.missing_table",
      },
      {
        name: "blocked_by_bad",
        dependsOn: ["bad_model"],
        sql: "create table if not exists phase6_dest.blocked_by_bad as select 1 as n",
      },
    ];
    for (const model of models) {
      const response = await app.inject({
        method: "POST",
        url: "/api/connections/p6-sync/transforms",
        headers: auth,
        payload: model,
      });
      expect(response.statusCode).toBe(201);
    }

    const quality = [
      { name: "items-present", stream: "items", kind: "row_count", config: { min: 1 } },
      { name: "items-empty-guard", stream: "items", kind: "row_count", config: { min: 1_000 } },
      { name: "name-not-null", stream: "items", kind: "null_fraction", column: "name", config: { max_fraction: 0 } },
      { name: "fresh-updated", stream: "items", kind: "freshness", column: "updated_at", config: { max_age_seconds: 86_400 } },
      { name: "id-unique", stream: "items", kind: "duplicate_count", column: "id", config: { max_duplicates: 0 } },
      { name: "amount-not-null", stream: "items", kind: "null_fraction", column: "amount", config: { max_fraction: 0 } },
    ];
    for (const check of quality) {
      const response = await app.inject({
        method: "POST",
        url: "/api/connections/p6-sync/quality",
        headers: auth,
        payload: check,
      });
      expect(response.statusCode).toBe(201);
    }

    const sync = await app.inject({ method: "POST", url: "/api/connections/p6-sync/sync", headers: auth });
    expect(sync.statusCode).toBe(202);
    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("succeeded");

    const run = await env.db.query<{ status: string; results: Array<{ name: string; status: string }> }>(
      "select status, results from transform_runs where connection_id = (select id from connections where name = 'p6-sync') order by started_at desc limit 1",
    );
    expect(run.rows[0]?.status).toBe("partial");
    const results = run.rows[0]?.results ?? [];
    expect(results.find((entry) => entry.name === "base_mart")?.status).toBe("succeeded");
    expect(results.find((entry) => entry.name === "agg_mart")?.status).toBe("succeeded");
    expect(results.find((entry) => entry.name === "bad_model")?.status).toBe("failed");
    expect(results.find((entry) => entry.name === "blocked_by_bad")?.status).toBe("skipped");

    const mart = await env.db.query<{ n: number }>("select n from phase6_dest.agg_mart");
    expect(Number(mart.rows[0]?.n)).toBe(20);
    const blocked = await env.db.query("select 1 from information_schema.tables where table_schema = 'phase6_dest' and table_name = 'blocked_by_bad'");
    expect(blocked.rows.length).toBe(0);

    const checks = await app.inject({ method: "GET", url: "/api/connections/p6-sync/quality", headers: auth });
    const list = body<{ checks: Array<{ name: string; last_status: string; last_sample: unknown }> }>(checks).checks;
    expect(list.find((check) => check.name === "items-present")?.last_status).toBe("passed");
    expect(list.find((check) => check.name === "items-empty-guard")?.last_status).toBe("failed");
    expect(list.find((check) => check.name === "name-not-null")?.last_status).toBe("passed");
    expect(list.find((check) => check.name === "id-unique")?.last_status).toBe("passed");
    expect(list.find((check) => check.name === "amount-not-null")?.last_status).toBe("failed");
    expect(list.find((check) => check.name === "amount-not-null")?.last_sample).not.toBeNull();

    const resultsResponse = await app.inject({
      method: "GET",
      url: "/api/quality/results?connection_id=" + encodeURIComponent(
        (await env.db.query<{ id: string }>("select id from connections where name = 'p6-sync'")).rows[0]!.id,
      ),
      headers: auth,
    });
    expect(resultsResponse.statusCode).toBe(200);
    expect(responseCount(resultsResponse)).toBeGreaterThanOrEqual(5);
  }, 120_000);

  it("scopes quality results to the caller's workspace and requires authentication", async () => {
    const check = (
      await env.db.query<{ id: string }>("select id from quality_checks order by created_at, id limit 1")
    ).rows[0];
    expect(check).toBeDefined();

    const foreignWorkspace = "99999999-9999-4999-8999-999999999999";
    await env.db.query(
      "insert into workspaces (id, name) values ($1, 'foreign-quality') on conflict (id) do nothing",
      [foreignWorkspace],
    );
    await env.db.query(
      `insert into quality_results (workspace_id, check_id, status, observed, sample)
       values ($1, $2, 'failed', 1, $3::jsonb)`,
      [foreignWorkspace, check!.id, JSON.stringify({ leaker: "cross-workspace-sample" })],
    );
    try {
      const response = await app.inject({ method: "GET", url: "/api/quality/results", headers: auth });
      expect(response.statusCode).toBe(200);
      expect(response.body).not.toContain("cross-workspace-sample");

      const unauthenticated = await app.inject({ method: "GET", url: "/api/quality/results" });
      expect(unauthenticated.statusCode).toBe(401);
    } finally {
      await env.db.query("delete from workspaces where id = $1", [foreignWorkspace]);
    }
  });

  it("exposes a derivable lineage graph and usage totals", async () => {
    const lineage = await app.inject({ method: "GET", url: "/api/lineage", headers: auth });
    expect(lineage.statusCode).toBe(200);
    const graph = body<{ nodes: Array<{ id: string; type: string }>; edges: Array<{ from: string; to: string }> }>(lineage);
    expect(graph.nodes.some((node) => node.type === "source")).toBe(true);
    expect(graph.nodes.some((node) => node.type === "stream")).toBe(true);
    expect(graph.nodes.some((node) => node.type === "dataset")).toBe(true);
    expect(graph.nodes.some((node) => node.type === "transform" && node.id.endsWith("base_mart"))).toBe(true);
    expect(graph.edges.some((edge) => edge.from.startsWith("source:") && edge.to.startsWith("stream:"))).toBe(true);
    expect(graph.edges.some((edge) => edge.from.startsWith("stream:") && edge.to.startsWith("dataset:"))).toBe(true);

    const usage = await app.inject({ method: "GET", url: "/api/usage?days=30", headers: auth });
    expect(usage.statusCode).toBe(200);
    const report = body<{ total_records?: number; totals: { records: number; bytes: number }; connections: Array<{ name: string; records: number; jobs: number }> }>(usage);
    expect(report.totals.records).toBeGreaterThanOrEqual(20);
    expect(report.totals.bytes).toBeGreaterThan(0);
    expect(report.connections.find((row) => row.name === "p6-sync")?.jobs).toBe(1);
  });

  it("validates quality definitions and emits OpenLineage payloads", async () => {
    const invalid = await app.inject({
      method: "POST",
      url: "/api/connections/p6-sync/quality",
      headers: auth,
      payload: { name: "bad-column", stream: "items", kind: "null_fraction", column: "nope", config: { max_fraction: 0 } },
    });
    expect(invalid.statusCode).toBe(400);

    let captured = "";
    const server = Bun.serve({
      port: 0,
      fetch: async (request) => {
        captured = await request.text();
        return new Response("ok");
      },
    });
    try {
      const ok = await emitOpenLineage(
        {
          runId: "run-1",
          jobName: "p6-sync",
          inputs: [{ namespace: "postgres://src", name: "src.items" }],
          outputs: [{ namespace: "postgres://dest", name: "phase6_dest.items" }],
        },
        { url: `http://127.0.0.1:${server.port}`, timeoutMs: 2_000 },
      );
      expect(ok).toBe(true);
      const event = JSON.parse(captured) as { eventType: string; job: { name: string }; inputs: unknown[] };
      expect(event.eventType).toBe("COMPLETE");
      expect(event.job.name).toBe("p6-sync");
      expect(event.inputs).toHaveLength(1);
    } finally {
      server.stop(true);
    }
  });
});

function responseCount(response: { body: string }): number {
  return body<{ results: unknown[] }>(response).results.length;
}
