import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { ProxyAllowlist } from "../../src/api/auth.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import type { EncryptedValue } from "../../src/core/crypto.ts";
import type { FastifyInstance } from "fastify";

let env: TestEnv;
let app: FastifyInstance;
let proxyApp: FastifyInstance;
const token = "test-token-123";
const auth = { authorization: `Bearer ${token}` };
let draining = false;

async function json(response: { body: string }): Promise<Record<string, unknown>> {
  return JSON.parse(response.body) as Record<string, unknown>;
}

describe("REST API", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 60, 0);
    app = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      isDraining: () => draining,
      logger: false,
      webRoot: "/nonexistent",
    });
    proxyApp = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      auth: {
        mode: "proxy",
        header: "X-Auth-Request-Email",
        trustedProxies: new ProxyAllowlist(["127.0.0.0/8"]),
        adminPrincipals: ["admin@example.com"],
        editorPrincipals: ["*@example.com"],
        defaultRole: "viewer",
        allowToken: false,
        signOutUrl: null,
      },
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  afterAll(async () => {
    await proxyApp?.close();
    await app?.close();
    await env?.stop();
  });

  it("requires a token", async () => {
    const response = await app.inject({ method: "GET", url: "/api/connections" });
    expect(response.statusCode).toBe(401);
  });

  it("reports readiness and fails it while draining", async () => {
    try {
      draining = false;
      const ready = await app.inject({ method: "GET", url: "/api/ready" });
      expect(ready.statusCode).toBe(200);
      expect((await json(ready)).status).toBe("ready");

      draining = true;
      const drainingResponse = await app.inject({ method: "GET", url: "/api/ready" });
      expect(drainingResponse.statusCode).toBe(503);
      expect((await json(drainingResponse)).status).toBe("draining");
    } finally {
      draining = false;
    }
  });

  it("creates endpoints and runs a sync through the queue", async () => {
    const sourceResponse = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: { name: "src", connector: "source-postgres", config: { url: env.url, schemas: ["src"] } },
    });
    expect(sourceResponse.statusCode).toBe(201);

    const destResponse = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "dw",
        connector: "destination-postgres",
        config: { url: env.url, schema: "api_dest" },
      },
    });
    expect(destResponse.statusCode).toBe(201);

    const connectionResponse = await app.inject({
      method: "POST",
      url: "/api/connections",
      headers: auth,
      payload: {
        name: "api-sync",
        source: "src",
        destination: "dw",
        streams: [{ stream: "items", read: "incremental", write: "append_deduped", cursor: "updated_at" }],
      },
    });
    expect(connectionResponse.statusCode).toBe(201);

    const syncResponse = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/sync",
      headers: auth,
    });
    expect(syncResponse.statusCode).toBe(202);
    const job = (await json(syncResponse)).job as { id: string; status: string };
    expect(job.status).toBe("pending");

    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.processed).toBe(true);
    expect(processed.status).toBe("succeeded");

    const jobResponse = await app.inject({ method: "GET", url: `/api/jobs/${job.id}`, headers: auth });
    const finalJob = (await json(jobResponse)) as {
      job: { status: string };
      attempts: Array<{ n: number; status: string }>;
    };
    expect(finalJob.job.status).toBe("succeeded");
    expect(finalJob.attempts).toHaveLength(1);
    expect(finalJob.attempts[0]).toMatchObject({ n: 1, status: "succeeded" });

    const logsResponse = await app.inject({ method: "GET", url: `/api/jobs/${job.id}/logs`, headers: auth });
    const logs = (await json(logsResponse)).logs as Array<{ message: string }>;
    expect(logs.some((log) => log.message.includes("sync finished"))).toBe(true);
    expect(
      logs.some((log) => log.message.includes("starting incremental/append_deduped (60 records)")),
    ).toBe(true);

    const connections = await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    const list = (await json(connections)).connections as Array<{ name: string; stream_count: number }>;
    expect(list.find((entry) => entry.name === "api-sync")?.stream_count).toBe(1);
  }, 120_000);

  it("returns every attempt error, including one overwritten by cancellation", async () => {
    const connection = await env.db.query<{ id: string }>(
      "select id from connections where workspace_id = $1 and name = 'api-sync'",
      [env.workspace.id],
    );
    const jobId = randomUUID();
    await env.db.query(
      `insert into jobs (id, workspace_id, connection_id, status, attempts, error_class, error_message)
       values ($1, $2, $3, 'cancelled', 2, 'cancelled', 'cancelled')`,
      [jobId, env.workspace.id, connection.rows[0]!.id],
    );
    await env.db.query(
      `insert into attempts (id, job_id, n, status, error_class, error_message)
       values ($1, $3, 1, 'failed', 'platform', 'job timed out after 86400s'),
              ($2, $3, 2, 'cancelled', 'cancelled', 'cancelled')`,
      [randomUUID(), randomUUID(), jobId],
    );

    const response = await app.inject({ method: "GET", url: `/api/jobs/${jobId}`, headers: auth });
    const body = (await json(response)) as {
      job: { status: string };
      attempts: Array<{ n: number; status: string; error_message: string | null }>;
    };
    expect(body.job.status).toBe("cancelled");
    expect(body.attempts.map((attempt) => [attempt.n, attempt.status, attempt.error_message])).toEqual([
      [1, "failed", "job timed out after 86400s"],
      [2, "cancelled", "cancelled"],
    ]);
  }, 120_000);

  it("accepts a manual stream selection", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/sync",
      headers: auth,
      payload: { streams: [{ namespace: "src", stream: "items" }] },
    });
    expect(response.statusCode).toBe(202);
    const job = (await json(response)).job as {
      id: string;
      streams: Array<{ namespace: string; stream: string }>;
    };
    expect(job.streams).toEqual([{ namespace: "src", stream: "items" }]);

    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.processed).toBe(true);
    expect(processed.status).toBe("succeeded");

    const invalid = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/sync",
      headers: auth,
      payload: { streams: [{ namespace: "src", stream: "missing" }] },
    });
    expect(invalid.statusCode).toBe(400);
  }, 120_000);

  it("paginates jobs and returns range statistics", async () => {
    const connection = await env.db.query<{ id: string }>(
      "select id from connections where workspace_id = $1 and name = 'api-sync'",
      [env.workspace.id],
    );
    const connectionId = connection.rows[0]!.id;
    for (let index = 0; index < 5; index += 1) {
      await env.db.query(
        `insert into jobs (id, workspace_id, connection_id, status, created_at)
         values ($1, $2, $3, $4, now() - ($5 || ' minutes')::interval)`,
        [
          randomUUID(),
          env.workspace.id,
          connectionId,
          index % 2 === 0 ? "succeeded" : "failed",
          String(index * 5),
        ],
      );
    }

    const first = await app.inject({ method: "GET", url: "/api/jobs?limit=2&offset=0", headers: auth });
    expect(first.statusCode).toBe(200);
    const firstPage = (await json(first)) as {
      jobs: Array<{ id: string }>;
      total: number;
    };
    expect(firstPage.jobs).toHaveLength(2);
    expect(firstPage.total).toBeGreaterThanOrEqual(5);

    const second = await app.inject({ method: "GET", url: "/api/jobs?limit=2&offset=2", headers: auth });
    const secondPage = (await json(second)) as { jobs: Array<{ id: string }> };
    expect(secondPage.jobs).toHaveLength(2);
    expect(secondPage.jobs.some((job) => firstPage.jobs.some((previous) => previous.id === job.id))).toBe(false);

    const statsResponse = await app.inject({
      method: "GET",
      url: "/api/jobs/stats?range=24h",
      headers: auth,
    });
    expect(statsResponse.statusCode).toBe(200);
    const stats = (await json(statsResponse)) as {
      totals: { total: number; succeeded: number; failed: number; cancelled: number; active: number };
      buckets: Array<{ succeeded: number; failed: number; cancelled: number; active: number }>;
    };
    expect(stats.buckets).toHaveLength(24);
    expect(stats.totals.total).toBeGreaterThanOrEqual(5);
    const bucketed = stats.buckets.reduce(
      (sum, bucket) => sum + bucket.succeeded + bucket.failed + bucket.cancelled + bucket.active,
      0,
    );
    expect(bucketed).toBe(stats.totals.total);

    const connections = await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    const summary = ((await json(connections)).connections as Array<{ id: string; last_run_at: string | null }>).find(
      (entry) => entry.id === connectionId,
    );
    expect(summary?.last_run_at).toBeTruthy();
  }, 120_000);

  it("adds newly discovered streams to an existing connection", async () => {
    await env.db.query("create table src.api_extra (id integer primary key, label text)");
    await env.db.query("insert into src.api_extra (id, label) values (1, 'one')");

    const refresh = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/discover",
      headers: auth,
    });
    expect(refresh.statusCode).toBe(200);
    expect((await json(refresh)).status).toBe("pending");

    const apply = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/schema/apply",
      headers: auth,
      payload: { includeNewStreams: false },
    });
    expect(apply.statusCode).toBe(200);

    const add = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/streams",
      headers: auth,
      payload: {
        streams: [
          {
            namespace: "src",
            stream: "api_extra",
            read: "full_refresh",
            write: "append",
            selectedFields: ["id", "label"],
            columnRenames: { label: "title" },
          },
        ],
      },
    });
    expect(add.statusCode).toBe(201);
    expect((await json(add)).added).toEqual(["src.api_extra"]);

    const bundle = await app.inject({ method: "GET", url: "/api/connections/api-sync", headers: auth });
    const streams = (await json(bundle)).streams as Array<{
      namespace: string;
      stream: string;
      selected: boolean;
      selected_fields: string[] | null;
      column_renames: Record<string, string>;
    }>;
    const added = streams.find(
      (stream) => stream.namespace === "src" && stream.stream === "api_extra" && stream.selected,
    );
    expect(added?.selected_fields).toEqual(["id", "label"]);
    expect(added?.column_renames).toEqual({ label: "title" });

    const duplicate = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/streams",
      headers: auth,
      payload: { streams: [{ namespace: "src", stream: "api_extra" }] },
    });
    expect(duplicate.statusCode).toBe(400);
    expect(duplicate.body).toContain("already configured");

    const missing = await app.inject({
      method: "POST",
      url: "/api/connections/api-sync/streams",
      headers: auth,
      payload: { streams: [{ namespace: "src", stream: "not_a_table" }] },
    });
    expect(missing.statusCode).toBe(400);
    expect(missing.body).toContain("not found in source");
  }, 120_000);

  it("removes a stream and its checkpoints while keeping the last stream", async () => {
    const connection = await env.db.query<{ id: string }>(
      "select id from connections where workspace_id = $1 and name = 'api-sync'",
      [env.workspace.id],
    );
    const connectionId = connection.rows[0]!.id;
    await env.db.query(
      `insert into states (connection_id, namespace, stream, version, data)
       values ($1, 'src', 'api_extra', 1, '{}'::jsonb)`,
      [connectionId],
    );
    await env.db.query(
      `insert into cdc_status (connection_id, namespace, stream, slot, last_lsn)
       values ($1, 'src', 'api_extra', 'slot', '0/0')`,
      [connectionId],
    );
    await env.db.query(
      `insert into quality_checks (id, workspace_id, connection_id, namespace, stream, name, kind, config)
       values ($1, $2, $3, 'src', 'api_extra', 'api-extra-present', 'row_count', '{"min":1}'::jsonb)`,
      [randomUUID(), env.workspace.id, connectionId],
    );

    const removed = await app.inject({
      method: "DELETE",
      url: "/api/connections/api-sync/streams/src/api_extra",
      headers: auth,
    });
    expect(removed.statusCode).toBe(204);

    const bundle = await app.inject({ method: "GET", url: "/api/connections/api-sync", headers: auth });
    const streams = (await json(bundle)).streams as Array<{ namespace: string; stream: string }>;
    expect(streams.some((stream) => stream.namespace === "src" && stream.stream === "api_extra")).toBe(false);
    expect(streams.some((stream) => stream.namespace === "src" && stream.stream === "items")).toBe(true);

    const state = await env.db.query("select 1 from states where connection_id = $1 and namespace = 'src' and stream = 'api_extra'", [
      connectionId,
    ]);
    expect(state.rows).toHaveLength(0);
    const cdc = await env.db.query("select 1 from cdc_status where connection_id = $1 and namespace = 'src' and stream = 'api_extra'", [
      connectionId,
    ]);
    expect(cdc.rows).toHaveLength(0);
    const quality = await env.db.query("select 1 from quality_checks where connection_id = $1 and namespace = 'src' and stream = 'api_extra'", [
      connectionId,
    ]);
    expect(quality.rows).toHaveLength(0);

    const last = await app.inject({
      method: "DELETE",
      url: "/api/connections/api-sync/streams/src/items",
      headers: auth,
    });
    expect(last.statusCode).toBe(400);
    expect(last.body).toContain("last stream");
  }, 120_000);

  it("updates endpoints and records connectivity checks", async () => {
    const sourceResponse = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: {
        name: "editable-src",
        connector: "source-postgres",
        config: { url: env.url, schemas: ["src"] },
        check: true,
      },
    });
    expect(sourceResponse.statusCode).toBe(201);
    const source = (await json(sourceResponse)).source as {
      id: string;
      name: string;
      last_check_ok: boolean | null;
      created_at: string;
      created_by: string | null;
    };
    expect(source.last_check_ok).toBe(true);
    expect(source.created_by).toBe("env-token");
    expect(source.created_at).toBeTruthy();

    const sourceUpdate = await app.inject({
      method: "PUT",
      url: `/api/sources/${source.id}`,
      headers: auth,
      payload: {
        name: "editable-src-renamed",
        connector: "source-postgres",
        config: { url: env.url, schemas: ["src"] },
        check: true,
      },
    });
    expect(sourceUpdate.statusCode).toBe(200);
    expect((await json(sourceUpdate)).source).toMatchObject({ name: "editable-src-renamed" });

    const destinationResponse = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "editable-dw",
        connector: "destination-postgres",
        config: { url: env.url, schema: "edit_dest" },
        check: true,
      },
    });
    expect(destinationResponse.statusCode).toBe(201);
    const destination = (await json(destinationResponse)).destination as {
      id: string;
      last_check_ok: boolean | null;
      created_at: string;
      created_by: string | null;
    };
    expect(destination.last_check_ok).toBe(true);
    expect(destination.created_by).toBe("env-token");
    expect(destination.created_at).toBeTruthy();

    const destinationUpdate = await app.inject({
      method: "PUT",
      url: `/api/destinations/${destination.id}`,
      headers: auth,
      payload: {
        name: "editable-dw-renamed",
        connector: "destination-postgres",
        config: { url: env.url, schema: "edit_dest" },
        check: true,
      },
    });
    expect(destinationUpdate.statusCode).toBe(200);
    expect((await json(destinationUpdate)).destination).toMatchObject({ name: "editable-dw-renamed" });

    const check = await app.inject({
      method: "POST",
      url: "/api/connectors/source-postgres/check",
      headers: auth,
      payload: { config: { url: env.url, schemas: ["src"] } },
    });
    expect(check.statusCode).toBe(200);
    expect((await json(check)).ok).toBe(true);

    const destinationCheck = await app.inject({
      method: "POST",
      url: "/api/connectors/destination-postgres/check",
      headers: auth,
      payload: { config: { url: env.url, schema: "edit_dest" } },
    });
    expect(destinationCheck.statusCode).toBe(200);
    expect((await json(destinationCheck)).ok).toBe(true);
  }, 120_000);

  it("lists selectable connector options without saving", async () => {
    const fake = Bun.serve({
      port: 0,
      fetch(request) {
        const url = new URL(request.url);
        if (request.headers.get("authorization") !== "Bearer opts-token") {
          return Response.json({ code: "unauthorized" }, { status: 401 });
        }
        if (url.pathname === "/forms") {
          return Response.json({
            items: [
              { id: "form-a", title: "Customer survey" },
              { id: "form-b", title: "Partner form" },
            ],
          });
        }
        return new Response("not found", { status: 404 });
      },
    });
    const previous = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    try {
      const response = await app.inject({
        method: "POST",
        url: "/api/connectors/source-typeform/options",
        headers: auth,
        payload: {
          field: "form_ids",
          config: {
            token: "opts-token",
            base_url: `http://127.0.0.1:${fake.port}`,
            request_interval_ms: 0,
          },
        },
      });
      expect(response.statusCode).toBe(200);
      expect(await json(response)).toEqual({
        options: [
          { value: "form-a", label: "Customer survey", description: "form-a" },
          { value: "form-b", label: "Partner form", description: "form-b" },
        ],
      });

      const secret = await app.inject({
        method: "POST",
        url: "/api/secrets",
        headers: auth,
        payload: { key: "typeform-options-token", value: "opts-token" },
      });
      expect(secret.statusCode).toBe(201);
      const editor = await app.inject({
        method: "POST",
        url: "/api/tokens",
        headers: auth,
        payload: { name: "options-editor", role: "editor" },
      });
      expect(editor.statusCode).toBe(201);
      const editorResponse = await app.inject({
        method: "POST",
        url: "/api/connectors/source-typeform/options",
        headers: { authorization: `Bearer ${(await json(editor)).token}` },
        payload: {
          field: "form_ids",
          config: {
            token: "secret://typeform-options-token",
            base_url: `http://127.0.0.1:${fake.port}`,
            request_interval_ms: 0,
          },
        },
      });
      expect(editorResponse.statusCode).toBe(200);
      expect(await json(editorResponse)).toEqual(await json(response));

      const unsupported = await app.inject({
        method: "POST",
        url: "/api/connectors/source-postgres/options",
        headers: auth,
        payload: { field: "url", config: { url: env.url } },
      });
      expect(unsupported.statusCode).toBe(400);
    } finally {
      fake.stop(true);
      if (previous === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
      else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previous;
    }
  }, 30_000);

  it("rejects endpoint configs with missing required fields", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: auth,
      payload: {
        name: "bad-bigquery",
        connector: "destination-bigquery",
        config: { project_id: "project-only" },
        check: false,
      },
    });
    expect(response.statusCode).toBe(400);
    expect(response.body).toContain("dataset");
  });

  it("rejects invalid sync mode combinations before writing anything", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/connections",
      headers: auth,
      payload: {
        name: "bad-combo",
        source: "src",
        destination: "dw",
        streams: [
          { stream: "items", read: "incremental", write: "append_deduped", cursor: "updated_at", primaryKeys: [] },
        ],
      },
    });
    expect(response.statusCode).toBe(400);
    expect(response.body).toContain("primary key");
  });

  it("supports secret refs without exposing values", async () => {
    const secretResponse = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: {
        key: "pgurl",
        name: "Primary Postgres URL",
        value: env.url,
        description: "Primary Postgres URL",
      },
    });
    expect(secretResponse.statusCode).toBe(201);
    expect(await json(secretResponse)).toMatchObject({ key: "pgurl", name: "Primary Postgres URL" });

    const typed = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { name: "json-secret", value: "{\"a\":1}", kind: "json", description: "JSON config for tests" },
    });
    expect(typed.statusCode).toBe(201);
    const invalid = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { name: "bad-json", value: "{", kind: "json" },
    });
    expect(invalid.statusCode).toBe(400);

    const list = await app.inject({ method: "GET", url: "/api/secrets", headers: auth });
    expect(list.body).toContain("pgurl");
    expect(list.body).not.toContain(env.url);
    const secretRows = (await json(list)).secrets as Array<{
      key: string;
      name: string;
      kind: string;
      description: string;
      updated_by: string;
      updated_at: string;
    }>;
    expect(secretRows.find((secret) => secret.key === "pgurl")).toMatchObject({
      key: "pgurl",
      name: "Primary Postgres URL",
      kind: "string",
      description: "Primary Postgres URL",
      updated_by: "env-token",
    });
    expect(secretRows.find((secret) => secret.key === "json-secret")).toMatchObject({
      key: "json-secret",
      name: "json-secret",
      kind: "json",
      description: "JSON config for tests",
      updated_by: "env-token",
    });
    expect(secretRows.every((secret) => secret.updated_at)).toBe(true);

    const sourceResponse = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: { name: "src-secret", connector: "source-postgres", config: { url: "secret://pgurl", schemas: ["src"] } },
    });
    expect(sourceResponse.statusCode).toBe(201);

    const discover = await app.inject({ method: "POST", url: "/api/sources/src-secret/discover", headers: auth });
    expect(discover.statusCode).toBe(200);
    const body = await json(discover);
    const catalog = body.catalog as { streams: Array<{ name: string }> };
    expect(catalog.streams.some((stream) => stream.name === "items")).toBe(true);
  });

  it("overwrites only a secret value and keeps its name and kind", async () => {
    const created = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: {
        key: "rotate-me",
        name: "Rotating JSON",
        value: "{\"a\":1}",
        kind: "json",
        description: "Rotating JSON",
      },
    });
    expect(created.statusCode).toBe(201);

    const updated = await app.inject({
      method: "PATCH",
      url: "/api/secrets/rotate-me",
      headers: auth,
      payload: { value: "{\"a\":2}" },
    });
    expect(updated.statusCode).toBe(200);
    expect(await json(updated)).toMatchObject({
      key: "rotate-me",
      name: "Rotating JSON",
      kind: "json",
      description: "Rotating JSON",
    });

    const fixedValueTime = "2026-01-01T00:00:00.000Z";
    await env.db.query("update secrets set updated_at = $2, updated_by = $3 where name = $1", [
      "rotate-me",
      fixedValueTime,
      "original-actor",
    ]);

    const descriptionOnly = await app.inject({
      method: "PATCH",
      url: "/api/secrets/rotate-me",
      headers: auth,
      payload: { description: "Updated description" },
    });
    expect(descriptionOnly.statusCode).toBe(200);
    expect(await json(descriptionOnly)).toMatchObject({
      description: "Updated description",
      updated_by: "original-actor",
    });

    const afterDescription = await env.db.query<{ updated_at: Date; updated_by: string }>(
      "select updated_at, updated_by from secrets where name = $1",
      ["rotate-me"],
    );
    expect(afterDescription.rows[0]?.updated_at.toISOString()).toBe(fixedValueTime);
    expect(afterDescription.rows[0]?.updated_by).toBe("original-actor");

    const noChanges = await app.inject({
      method: "PATCH",
      url: "/api/secrets/rotate-me",
      headers: auth,
      payload: {},
    });
    expect(noChanges.statusCode).toBe(400);

    const stored = await env.db.query<{ encrypted: EncryptedValue; kind: string }>(
      "select encrypted, kind from secrets where name = $1",
      ["rotate-me"],
    );
    expect(stored.rows[0]!.kind).toBe("json");
    expect(env.secretBox.decrypt(stored.rows[0]!.encrypted)).toBe("{\"a\":2}");

    const extra = await app.inject({
      method: "PATCH",
      url: "/api/secrets/rotate-me",
      headers: auth,
      payload: { value: "{\"a\":3}", name: "Renamed label", kind: "string" },
    });
    expect(extra.statusCode).toBe(200);
    expect(await json(extra)).toMatchObject({ key: "rotate-me", name: "Renamed label" });
    const list = await app.inject({ method: "GET", url: "/api/secrets", headers: auth });
    const secretRows = (await json(list)).secrets as Array<{
      key: string;
      name: string;
      kind: string;
      description: string;
      updated_by: string;
      updated_at: string;
    }>;
    expect(secretRows.find((secret) => secret.key === "rotate-me")).toMatchObject({
      key: "rotate-me",
      name: "Renamed label",
      kind: "json",
      description: "Updated description",
      updated_by: "env-token",
    });
    expect(list.body).toContain("Renamed label");

    const replacedWithoutLabel = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { key: "rotate-me", value: "{\"a\":4}", kind: "json" },
    });
    expect(replacedWithoutLabel.statusCode).toBe(201);
    expect(await json(replacedWithoutLabel)).toMatchObject({ key: "rotate-me", name: "Renamed label" });

    const afterValue = await env.db.query<{ updated_at: Date; updated_by: string }>(
      "select updated_at, updated_by from secrets where name = $1",
      ["rotate-me"],
    );
    expect(afterValue.rows[0]!.updated_at.getTime()).toBeGreaterThan(new Date(fixedValueTime).getTime());
    expect(afterValue.rows[0]!.updated_by).toBe("env-token");

    const invalid = await app.inject({
      method: "PATCH",
      url: "/api/secrets/rotate-me",
      headers: auth,
      payload: { value: "{" },
    });
    expect(invalid.statusCode).toBe(400);

    const missing = await app.inject({
      method: "PATCH",
      url: "/api/secrets/does-not-exist",
      headers: auth,
      payload: { value: "x" },
    });
    expect(missing.statusCode).toBe(404);

    await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { name: "counter", value: "1", kind: "number" },
    });
    const badNumber = await app.inject({
      method: "PATCH",
      url: "/api/secrets/counter",
      headers: auth,
      payload: { value: "not-a-number" },
    });
    expect(badNumber.statusCode).toBe(400);
  });

  it("cancels a queued job", async () => {
    const sync = await app.inject({ method: "POST", url: "/api/connections/api-sync/sync", headers: auth });
    const job = (await json(sync)).job as { id: string };
    const cancel = await app.inject({ method: "POST", url: `/api/jobs/${job.id}/cancel`, headers: auth });
    expect(cancel.statusCode).toBe(200);
    expect((await json(cancel)).cancelled).toBe(true);
    const state = await env.db.query<{ status: string }>("select status from jobs where id = $1", [job.id]);
    expect(state.rows[0]?.status).toBe("cancelled");
    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.processed).toBe(false);
  });

  it("exposes the auth mode without requiring credentials", async () => {
    const response = await proxyApp.inject({ method: "GET", url: "/api/auth/config" });
    expect(response.statusCode).toBe(200);
    expect(await json(response)).toMatchObject({
      mode: "proxy",
      token_required: false,
      token_accepted: false,
      identity_header: "X-Auth-Request-Email",
    });
  });

  it("accepts a trusted proxy identity and enforces its role", async () => {
    const viewer = await proxyApp.inject({
      method: "GET",
      url: "/api/connections",
      remoteAddress: "127.0.0.1",
      headers: { "x-auth-request-email": "user@example.com" },
    });
    expect(viewer.statusCode).toBe(200);

    const editor = await proxyApp.inject({
      method: "GET",
      url: "/api/tokens",
      remoteAddress: "127.0.0.1",
      headers: { "x-auth-request-email": "user@example.com" },
    });
    expect(editor.statusCode).toBe(403);

    const admin = await proxyApp.inject({
      method: "GET",
      url: "/api/tokens",
      remoteAddress: "127.0.0.1",
      headers: { "x-auth-request-email": "admin@example.com" },
    });
    expect(admin.statusCode).toBe(200);
  });

  it("rejects untrusted peers and missing proxy identities", async () => {
    const untrusted = await proxyApp.inject({
      method: "GET",
      url: "/api/connections",
      remoteAddress: "203.0.113.9",
      headers: { "x-auth-request-email": "admin@example.com" },
    });
    expect(untrusted.statusCode).toBe(401);

    const missing = await proxyApp.inject({
      method: "GET",
      url: "/api/connections",
      remoteAddress: "127.0.0.1",
    });
    expect(missing.statusCode).toBe(401);
    expect(await json(missing)).toMatchObject({ error: expect.stringContaining("X-Auth-Request-Email") });

    const tokenIgnored = await proxyApp.inject({
      method: "GET",
      url: "/api/connections",
      remoteAddress: "127.0.0.1",
      headers: auth,
    });
    expect(tokenIgnored.statusCode).toBe(401);
  });
});
