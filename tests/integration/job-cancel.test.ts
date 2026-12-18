import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { destCount, startEnv, tableExists } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { runTransforms } from "../../src/runtime/transforms.ts";
import { createTransformModel } from "../../src/db/transform-repo.ts";
import { CancelledError } from "../../src/core/errors.ts";

let env: TestEnv;
let app: FastifyInstance;
let server: ReturnType<typeof Bun.serve>;
let baseUrl: string;
const token = "cancel-token";
const auth = { authorization: `Bearer ${token}` };
const previousPrivateNetwork = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

async function waitFor(check: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  // The worker polls cancellation on a real 2s interval and reads a real HTTP source;
  // fake timers cannot drive those platform calls, so wait on actual job state.
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (await check()) return;
    await Bun.sleep(25);
  }
  throw new Error("timed out waiting for condition");
}

describe("job cancellation", () => {
  beforeAll(async () => {
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    env = await startEnv();
    server = Bun.serve({
      port: 0,
      async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname !== "/users") return new Response("not found", { status: 404 });
        const page = Number(url.searchParams.get("page") ?? "1");
        if (page > 1) {
          // Keep the second page in flight until the client aborts, so cancellation
          // is the only way this sync can finish.
          await new Promise<void>((resolve) => {
            request.signal.addEventListener("abort", () => resolve(), { once: true });
          });
        }
        if (page > 30) return Response.json({ data: [] });
        return Response.json({ data: [{ id: page, name: `user${page}` }] });
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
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
      payload: {
        name: "cancel-src",
        connector: "source-http",
        config: {
          base_url: baseUrl,
          pagination: { type: "page", param: "page", size_param: "per_page", size: 1, start: 1 },
          streams: [
            {
              name: "users",
              path: "/users",
              records: "$.data[*]",
              namespace: "api",
              primary_key: ["id"],
            },
          ],
          max_pages: 100,
        },
      },
    });
    expect(source.statusCode).toBe(201);

    const destination = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "cancel-dw",
        connector: "destination-postgres",
        config: { url: env.url, schema: "cancel_dest" },
      },
    });
    expect(destination.statusCode).toBe(201);

    const connection = await app.inject({
      method: "POST",
      url: "/api/connections",
      headers: auth,
      payload: {
        name: "cancel-sync",
        source: "cancel-src",
        destination: "cancel-dw",
        streams: [{ stream: "users", namespace: "api", read: "full_refresh", write: "append" }],
      },
    });
    expect(connection.statusCode).toBe(201);
  }, 120_000);

  afterAll(async () => {
    await app?.close();
    server?.stop(true);
    await env?.stop();
    if (previousPrivateNetwork === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previousPrivateNetwork;
  });

  it("cancels a running job after the current batch", async () => {
    const sync = await app.inject({
      method: "POST",
      url: "/api/connections/cancel-sync/sync",
      headers: auth,
    });
    expect(sync.statusCode).toBe(202);
    const job = json<{ job: { id: string } }>(sync).job;

    const worker = processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false, batchSize: 1 });
    await waitFor(async () => {
      const row = await env.db.query<{ status: string }>("select status from jobs where id = $1", [job.id]);
      // The job is marked running before the destination table exists; counting first would throw.
      return (
        row.rows[0]?.status === "running" &&
        (await tableExists(env, "cancel_dest", "users")) &&
        (await destCount(env, "users", "cancel_dest")) > 0
      );
    });

    const cancel = await app.inject({
      method: "POST",
      url: `/api/jobs/${job.id}/cancel`,
      headers: auth,
    });
    expect(cancel.statusCode).toBe(200);
    expect(json<{ cancelled: boolean }>(cancel).cancelled).toBe(true);

    const processed = await worker;
    expect(processed.status).toBe("cancelled");

    const finalJob = await app.inject({ method: "GET", url: `/api/jobs/${job.id}`, headers: auth });
    expect(json<{ job: { status: string; error_class: string | null } }>(finalJob).job).toMatchObject({
      status: "cancelled",
      error_class: "cancelled",
    });

    const attempts = await env.db.query<{ status: string }>("select status from attempts where job_id = $1", [job.id]);
    expect(attempts.rows).toHaveLength(1);
    expect(attempts.rows[0]!.status).toBe("cancelled");

    const rows = await destCount(env, "users", "cancel_dest");
    expect(rows).toBeGreaterThan(0);
    expect(rows).toBeLessThan(30);
  }, 60_000);

  it("stops transforms when cancellation is requested", async () => {
    const connection = await env.db.query<{ id: string }>(
      "select id from connections where workspace_id = $1 and name = 'cancel-sync'",
      [env.workspace.id],
    );
    const connectionId = connection.rows[0]!.id;
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "should_not_run",
      sql: "create table cancel_dest.should_not_run as select 1 as id",
    });

    const controller = new AbortController();
    controller.abort();
    await expect(
      runTransforms(
        { db: env.db },
        {
          workspaceId: env.workspace.id,
          connectionId,
          jobId: null,
          destinationConnector: "destination-postgres",
          destinationConfig: { url: env.url, schema: "cancel_dest" },
          signal: controller.signal,
        },
      ),
    ).rejects.toThrow(CancelledError);

    const table = await env.db.query(
      "select 1 from information_schema.tables where table_schema = 'cancel_dest' and table_name = 'should_not_run'",
    );
    expect(table.rows).toHaveLength(0);
  }, 60_000);
});
