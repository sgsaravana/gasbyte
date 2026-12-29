import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import { createHmac } from "node:crypto";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, fakeJob, seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { putSecret } from "../../src/db/repo.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { exportWorkspace, importWorkspace } from "../../src/runtime/backup.ts";
import {
  deletePayloadTransformExecutionsBefore,
  listPayloadTransformExecutions,
  recordPayloadTransformExecution,
} from "../../src/db/payload-transform-execution-repo.ts";

const ADMIN_TOKEN = "payload-transform-admin-token";

interface TransformResponse {
  transformation: {
    id: string;
    name: string;
    enabled: boolean;
    headers: Record<string, string>;
    attributes: string[];
    attribute_types: Record<string, string>;
    payload_format: string;
    used_by?: number;
  };
}

interface StreamResponse {
  stream?: { namespace: string; stream: string };
  transformation?: {
    transformId: string;
    mode: string;
    payloadFormat?: "object" | "array" | null;
    responseFormat?: "same" | "object" | "array";
    responseAttribute?: string | null;
    attributeValues: Record<string, unknown>;
    batchSize: number;
    maxBytes: number;
    concurrency: number;
  } | null;
  error?: string;
}

interface DiagnosticsResponse {
  failure_kind: string;
  endpoint: string;
  request_body: string | null;
  request_body_truncated: boolean;
  status_code: number | null;
  status_text: string | null;
  content_type: string | null;
  response_body: string | null;
  response_body_truncated: boolean;
  request_id: string | null;
  retry_after: string | null;
  retryable: boolean;
  attempts: number;
  duration_ms: number;
  cause: string | null;
}

interface PreviewResponse {
  ok: boolean;
  skipped?: boolean;
  source_record?: Record<string, unknown>;
  request_payload?: unknown;
  response?: unknown;
  destination_record?: Record<string, unknown>;
  status_code?: number | null;
  duration_ms?: number;
  error?: string;
  diagnostics?: DiagnosticsResponse;
}

let env: TestEnv;
let api: FastifyInstance;
let sourceId: string;
let destinationId: string;
let connectionId: string;
let mockServer: ReturnType<typeof Bun.serve>;
let mockPort: number;
let mockMode: "ok" | "reject" | "error" | "bad_shape" = "ok";
let mockRateLimitRemaining = 0;
let mockRequests: Array<{ body: unknown; headers: Record<string, string> }> = [];

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

function columnBindings(mapping: Record<string, string>): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(mapping).map(([attribute, column]) => [
      attribute,
      { source: "column", column },
    ]),
  );
}

function authHeaders(): Record<string, string> {
  return { authorization: `Bearer ${ADMIN_TOKEN}` };
}

async function createTransform(
  overrides: Record<string, unknown> = {},
): Promise<TransformResponse["transformation"]> {
  const response = await api.inject({
    method: "POST",
    url: "/api/transformations",
    headers: authHeaders(),
    payload: {
      name: `redact-${Math.random().toString(36).slice(2, 8)}`,
      url: `http://127.0.0.1:${mockPort}/transform`,
      attributes: ["display_name", "amount"],
      allow_private_network: true,
      max_attempts: 1,
      ...overrides,
    },
  });
  expect(response.statusCode).toBe(201);
  return json<TransformResponse>(response).transformation;
}

async function bindStream(
  payload: Record<string, unknown>,
): Promise<{ statusCode: number; body: StreamResponse }> {
  const response = await api.inject({
    method: "PATCH",
    url: `/api/connections/${connectionId}/streams/src/items`,
    headers: authHeaders(),
    payload,
  });
  return { statusCode: response.statusCode, body: json<StreamResponse>(response) };
}

function transformRow(row: Record<string, unknown>): Record<string, unknown> {
  return {
    display_name: `REDACTED-${row.display_name}`,
    amount: Number(row.amount) * 2,
  };
}

async function destinationItemCount(): Promise<number> {
  const exists = await env.db.query<{ present: boolean }>(
    "select to_regclass('dest.items') is not null as present",
  );
  if (!exists.rows[0]?.present) return 0;
  const rows = await env.db.query<{ n: string }>("select count(*)::text as n from dest.items");
  return Number(rows.rows[0]?.n ?? 0);
}

function transformFullRow(row: Record<string, unknown>): Record<string, unknown> {
  const nameKey = "full_name" in row ? "full_name" : "name";
  return {
    ...row,
    [nameKey]: `ROW-${String(row[nameKey])}`,
    ...(typeof row.amount === "number" || typeof row.amount === "string"
      ? { amount: Number(row.amount) * 2 }
      : {}),
  };
}

function isRowObject(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    ("id" in value || "name" in value || "full_name" in value)
  );
}

function transformWrappedRow(item: Record<string, unknown>): Record<string, unknown> {
  const payloadAttribute = Object.keys(item).find((attribute) => {
    const value = item[attribute];
    return isRowObject(value) || (Array.isArray(value) && value.every(isRowObject));
  });
  const result: Record<string, unknown> = {};
  for (const [attribute, value] of Object.entries(item)) {
    if (attribute === payloadAttribute) {
      result[attribute] = Array.isArray(value)
        ? value.map((entry) => transformFullRow(entry as Record<string, unknown>))
        : transformFullRow(value as Record<string, unknown>);
    } else {
      result[attribute] = value;
    }
  }
  return result;
}

describe("payload transformations", () => {
  beforeAll(async () => {
    mockServer = Bun.serve({
      port: 0,
      fetch: async (request) => {
        const body = (await request.json()) as unknown;
        const headers: Record<string, string> = {};
        request.headers.forEach((value, key) => {
          headers[key] = value;
        });
        mockRequests.push({ body, headers });
        if (mockRateLimitRemaining > 0) {
          mockRateLimitRemaining -= 1;
          return new Response(JSON.stringify({ error: "rate limited" }), {
            status: 429,
            headers: {
              "content-type": "application/json",
              "retry-after": "0",
            },
          });
        }
        if (mockMode === "error") {
          return new Response(
            JSON.stringify({ error: "upstream failure", echoed: headers.authorization }),
            {
              status: 500,
              headers: {
                "content-type": "application/json",
                "x-request-id": "req-test-500",
                "retry-after": "15",
              },
            },
          );
        }
        if (mockMode === "reject") return new Response("rejected", { status: 400 });
        if (mockMode === "bad_shape") {
          return Response.json({ display_name: "only" });
        }
        if (new URL(request.url).pathname === "/row-transform") {
          if (Array.isArray(body)) {
            return Response.json(
              body.map((item) => transformWrappedRow(item as Record<string, unknown>)),
            );
          }
          return Response.json(transformWrappedRow(body as Record<string, unknown>));
        }
        if (new URL(request.url).pathname === "/batch-object-transform") {
          const payload = body as {
            items: Array<Record<string, unknown>>;
            keys: string;
          };
          return Response.json({
            items: payload.items.map((row) => transformFullRow(row)),
            keys: payload.keys,
          });
        }
        if (new URL(request.url).pathname === "/batch-object-response-attr") {
          const payload = body as {
            items: Array<Record<string, unknown>>;
            keys: string;
          };
          return Response.json({
            success: true,
            request_metadata: payload.keys,
            items: payload.items.map((row) => transformFullRow(row)),
          });
        }
        if (Array.isArray(body)) {
          return Response.json(body.map((row) => transformRow(row as Record<string, unknown>)));
        }
        const record = body as Record<string, unknown>;
        if (
          (Array.isArray(record.display_name) || Array.isArray(record.amount)) &&
          ("display_name" in record || "amount" in record)
        ) {
          const names = Array.isArray(record.display_name) ? record.display_name : [record.display_name];
          const amounts = Array.isArray(record.amount) ? record.amount : [record.amount];
          return Response.json({
            display_name: names.map((name) => `REDACTED-${String(name)}`),
            amount: amounts.map((amount) => Number(amount) * 2),
          });
        }
        return Response.json(transformRow(record));
      },
    });
    mockPort = mockServer.port ?? 0;
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    destinationId = endpoints.destination.id;
    await putSecret(
      env.db,
      env.workspace.id,
      "transform-token",
      "Transform token",
      env.secretBox.encrypt("s3cr3t-token"),
      "string",
    );
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "transform-pipeline",
        source: sourceId,
        destination: destinationId,
        streams: [
          {
            namespace: "src",
            stream: "items",
            read: "full_refresh",
            write: "overwrite",
            primaryKeys: ["id"],
            selectedFields: ["id", "name", "amount"],
          },
        ],
      },
    );
    connectionId = bundle.connection.id;
    api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: ADMIN_TOKEN,
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  beforeEach(async () => {
    mockMode = "ok";
    mockRateLimitRemaining = 0;
    mockRequests = [];
    await env.db.query("delete from payload_transform_executions");
    await env.db.query("delete from stream_transformations");
    await env.db.query("delete from payload_transforms");
    await env.db.query("delete from jobs");
    await env.db.query("delete from attempts");
    await env.db.query("delete from src.items");
    await env.db.query(
      `update stream_configs
          set selected_fields = array['id', 'name', 'amount'],
              column_renames = '{}'::jsonb,
              hashed_fields = '{}'::text[],
              write_mode = 'overwrite'
        where connection_id = $1`,
      [connectionId],
    );
  });

  afterAll(async () => {
    await api?.close();
    await env?.stop();
    mockServer?.stop(true);
  });

  it("creates, validates, tests, updates, and deletes transformations", async () => {
    const badUrl = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: { name: "bad-url", url: "ftp://example.test/x", attributes: ["email"] },
    });
    expect(badUrl.statusCode).toBe(400);

    const missingSecret = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: {
        name: "missing-secret",
        url: "https://example.test/x",
        attributes: ["email"],
        headers: { Authorization: "secret://missing-secret" },
      },
    });
    expect(missingSecret.statusCode).toBe(400);
    expect(missingSecret.body).toContain("missing secret");

    const duplicateAttributes = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: { name: "dup", url: "https://example.test/x", attributes: ["email", "email"] },
    });
    expect(duplicateAttributes.statusCode).toBe(400);

    const invalidType = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: {
        name: "bad-type",
        url: "https://example.test/x",
        attributes: ["email"],
        attribute_types: { email: "date" },
      },
    });
    expect(invalidType.statusCode).toBe(400);

    const created = await createTransform({
      name: "pii-redact",
      description: "redacts names and doubles amounts",
      headers: { Authorization: "secret://transform-token", "X-Extra": "1" },
    });
    expect(created.enabled).toBe(true);
    expect(created.attributes).toEqual(["display_name", "amount"]);
    expect(created.headers.Authorization).toBe("secret://transform-token");

    const listed = await api.inject({ method: "GET", url: "/api/transformations", headers: authHeaders() });
    expect(listed.statusCode).toBe(200);
    expect(json<{ transformations: TransformResponse["transformation"][] }>(listed).transformations[0]?.used_by).toBe(0);

    const rowTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${created.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { display_name: "Alice", amount: 5 } },
    });
    expect(rowTest.statusCode).toBe(200);
    const rowResult = json<{ ok: boolean; response: { display_name: string; amount: number } }>(rowTest);
    expect(rowResult.ok).toBe(true);
    expect(rowResult.response).toEqual({ display_name: "REDACTED-Alice", amount: 10 });
    expect(mockRequests).toHaveLength(1);
    expect(mockRequests[0]!.headers.authorization).toBe("s3cr3t-token");
    expect(mockRequests[0]!.headers["x-extra"]).toBe("1");
    expect(mockRequests[0]!.headers["idempotency-key"]).toMatch(/^[0-9a-f]{64}$/);

    const batchTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${created.id}/test`,
      headers: authHeaders(),
      payload: {
        mode: "batch",
        payload: { display_name: ["A", "B"], amount: [1, 2] },
      },
    });
    expect(batchTest.statusCode).toBe(200);
    expect(json<{ ok: boolean; response: unknown }>(batchTest).response).toEqual({
      display_name: ["REDACTED-A", "REDACTED-B"],
      amount: [2, 4],
    });

    const badShape = await api.inject({
      method: "POST",
      url: `/api/transformations/${created.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { display_name: "A" } },
    });
    expect(badShape.statusCode).toBe(200);
    const badShapeResult = json<{ ok: boolean; error: string }>(badShape);
    expect(badShapeResult.ok).toBe(false);
    expect(badShapeResult.error).toContain('missing attribute "amount"');

    mockMode = "error";
    const failedTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${created.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { display_name: "Alice", amount: 5 } },
    });
    expect(failedTest.statusCode).toBe(200);
    const failedResult = json<{
      ok: boolean;
      status_code: number | null;
      error: string;
      diagnostics?: DiagnosticsResponse;
    }>(failedTest);
    expect(failedResult.ok).toBe(false);
    expect(failedResult.status_code).toBe(500);
    expect(failedResult.error).toContain("HTTP 500");
    expect(failedResult.diagnostics?.failure_kind).toBe("http");
    expect(failedResult.diagnostics?.endpoint).toBe(`http://127.0.0.1:${mockPort}/transform`);
    expect(failedResult.diagnostics?.status_code).toBe(500);
    expect(failedResult.diagnostics?.content_type).toBe("application/json");
    expect(failedResult.diagnostics?.request_id).toBe("req-test-500");
    expect(failedResult.diagnostics?.retry_after).toBe("15");
    expect(failedResult.diagnostics?.retryable).toBe(true);
    expect(failedResult.diagnostics?.attempts).toBe(1);
    expect(failedResult.diagnostics?.request_body).toBe(
      JSON.stringify({ display_name: "Alice", amount: 5 }),
    );
    expect(failedResult.diagnostics?.request_body_truncated).toBe(false);
    expect(failedResult.diagnostics?.response_body).toContain("upstream failure");
    expect(failedResult.diagnostics?.response_body).not.toContain("s3cr3t-token");
    expect(failedResult.diagnostics?.response_body).toContain("[REDACTED]");

    mockMode = "bad_shape";
    const badResponseTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${created.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { display_name: "Alice", amount: 5 } },
    });
    const badResponseResult = json<{
      ok: boolean;
      error: string;
      diagnostics?: DiagnosticsResponse;
    }>(badResponseTest);
    expect(badResponseResult.ok).toBe(false);
    expect(badResponseResult.error).toContain('missing attribute "amount"');
    expect(badResponseResult.diagnostics?.failure_kind).toBe("invalid_shape");
    expect(badResponseResult.diagnostics?.request_body).toBe(
      JSON.stringify({ display_name: "Alice", amount: 5 }),
    );
    expect(badResponseResult.diagnostics?.response_body).toBe(
      JSON.stringify({ display_name: "only" }),
    );
    mockMode = "ok";

    const patched = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${created.id}`,
      headers: authHeaders(),
      payload: { name: "renamed-transform", enabled: false },
    });
    expect(patched.statusCode).toBe(200);
    expect(json<TransformResponse>(patched).transformation.name).toBe("renamed-transform");
    expect(json<TransformResponse>(patched).transformation.enabled).toBe(false);

    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/transformations/${created.id}`,
      headers: authHeaders(),
    });
    expect(deleted.statusCode).toBe(204);
  });

  it("validates stream mappings and protects bound transformations", async () => {
    const transform = await createTransform({ name: "bind-me" });
    await bindStream({ columnRenames: { name: "full_name" } });

    const missingAttribute = await bindStream({
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "full_name" }),
      },
    });
    expect(missingAttribute.statusCode).toBe(400);
    expect(missingAttribute.body.error).toContain("missing");

    const unknownColumn = await bindStream({
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "full_name", amount: "nope" }),
      },
    });
    expect(unknownColumn.statusCode).toBe(400);

    const duplicateColumn = await bindStream({
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "full_name", amount: "full_name" }),
      },
    });
    expect(duplicateColumn.statusCode).toBe(200);
    expect(duplicateColumn.body.transformation?.attributeValues).toEqual(
      columnBindings({ display_name: "full_name", amount: "full_name" }),
    );

    const bound = await bindStream({
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "full_name", amount: "amount" }),
        batchSize: 2,
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation).toMatchObject({
      transformId: transform.id,
      mode: "batch",
      attributeValues: columnBindings({ display_name: "full_name", amount: "amount" }),
    });

    const brokenRename = await bindStream({ columnRenames: {} });
    expect(brokenRename.statusCode).toBe(400);
    expect(brokenRename.body.error).toContain("not a selected destination column");
    const unchanged = await env.db.query<{ column_renames: Record<string, string> }>(
      "select column_renames from stream_configs where connection_id = $1 and stream = 'items'",
      [connectionId],
    );
    expect(unchanged.rows[0]?.column_renames).toEqual({ name: "full_name" });

    const connection = await api.inject({
      method: "GET",
      url: `/api/connections/${connectionId}`,
      headers: authHeaders(),
    });
    expect(connection.statusCode).toBe(200);
    const connectionBody = json<{ streams: Array<{ transformation?: StreamResponse["transformation"] }> }>(connection);
    expect(connectionBody.streams[0]?.transformation?.attributeValues).toEqual(
      columnBindings({ display_name: "full_name", amount: "amount" }),
    );

    const usage = await api.inject({
      method: "GET",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    const usageBody = json<{ transformation: { used_by: number }; usage: unknown[] }>(usage);
    expect(usageBody.transformation.used_by).toBe(1);
    expect(usageBody.usage).toHaveLength(1);

    const disable = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { enabled: false },
    });
    expect(disable.statusCode).toBe(409);

    const changeFormat = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { payload_format: "array" },
    });
    expect(changeFormat.statusCode).toBe(409);
    expect(changeFormat.body).toContain("payload format");

    const changeTypes = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { attribute_types: { display_name: "object", amount: "number" } },
    });
    expect(changeTypes.statusCode).toBe(409);
    expect(changeTypes.body).toContain("types");

    const deleteBound = await api.inject({
      method: "DELETE",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    expect(deleteBound.statusCode).toBe(409);

    const createdConnection = await api.inject({
      method: "POST",
      url: "/api/connections",
      headers: authHeaders(),
      payload: {
        name: "bound-at-create",
        source: sourceId,
        destination: destinationId,
        streams: [
          {
            namespace: "src",
            stream: "items",
            read: "full_refresh",
            write: "overwrite",
            selectedFields: ["id", "name", "amount"],
            transformation: {
              transformId: transform.id,
              mode: "row_parallel",
              attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
              concurrency: 2,
            },
          },
        ],
      },
    });
    expect(createdConnection.statusCode).toBe(201);
    const createdBody = json<{ streams: StreamResponse[] }>(createdConnection);
    expect(createdBody.streams[0]?.transformation?.mode).toBe("row_parallel");

    const cleared = await bindStream({ transformation: null });
    expect(cleared.statusCode).toBe(200);
    expect(cleared.body).toMatchObject({ transformation: null });

    await env.db.query("delete from connections where name = 'bound-at-create'");
    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    expect(deleted.statusCode).toBe(204);
  });

  it("includes transformation definitions and bindings in backup and restore", async () => {
    const transform = await createTransform({ name: "backed-up-transform" });
    const bound = await bindStream({
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
      },
    });
    expect(bound.statusCode).toBe(200);
    const backup = await exportWorkspace(env.db, env.workspace);
    expect(backup.tables.payload_transforms).toHaveLength(1);
    expect(backup.tables.stream_transformations).toHaveLength(1);

    const cleared = await bindStream({ transformation: null });
    expect(cleared.statusCode).toBe(200);
    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    expect(deleted.statusCode).toBe(204);

    const counts = await importWorkspace(env.db, env.workspace.id, backup);
    expect(counts.payload_transforms).toBe(1);
    expect(counts.stream_transformations).toBe(1);

    const restored = await api.inject({
      method: "GET",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    expect(restored.statusCode).toBe(200);
    const restoredBody = json<{ transformation: { used_by: number }; usage: unknown[] }>(restored);
    expect(restoredBody.transformation.used_by).toBe(1);
    expect(restoredBody.usage).toHaveLength(1);
  });

  it("transforms batches before writing and hashes after transformation", async () => {
    const transform = await createTransform({ name: "sync-transform" });
    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      hashedFields: ["name"],
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "full_name", amount: "amount" }),
        batchSize: 2,
      },
    });
    expect(bound.statusCode).toBe(200);

    await seedItems(env, 3);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(3);

    expect(mockRequests).toHaveLength(2);
    const firstBatch = mockRequests[0]!.body as {
      display_name: string[];
      amount: number[];
    };
    const secondBatch = mockRequests[1]!.body as {
      display_name: string[];
      amount: number[];
    };
    expect(firstBatch.display_name).toHaveLength(2);
    expect(secondBatch.display_name).toHaveLength(1);
    expect(firstBatch.display_name).toEqual(["item-1-0", "item-2-0"]);
    expect(Number(firstBatch.amount[0])).toBe(1.5);
    for (const request of mockRequests) {
      expect(request.headers["idempotency-key"]).toMatch(/^[0-9a-f]{64}$/);
      expect(request.headers["content-type"]).toBe("application/json");
    }

    const rows = await env.db.query<{ id: string; full_name: string; amount: string }>(
      "select id::text as id, full_name, amount::text as amount from dest.items order by id",
    );
    expect(rows.rows).toHaveLength(3);
    const expectedHash = createHmac("sha256", env.workspace.id)
      .update("REDACTED-item-1-0")
      .digest("hex");
    expect(rows.rows[0]!.full_name).toBe(expectedHash);
    expect(Number(rows.rows[0]!.amount)).toBe(3);
    expect(Number(rows.rows[2]!.amount)).toBe(9);

    const historyResponse = await api.inject({
      method: "GET",
      url: `/api/transformations/${transform.id}/executions`,
      headers: authHeaders(),
    });
    expect(historyResponse.statusCode).toBe(200);
    const history = json<{ executions: Array<Record<string, unknown>> }>(historyResponse).executions;
    expect(history).toHaveLength(1);
    expect(history[0]).toMatchObject({
      status: "succeeded",
      connection_name: "transform-pipeline",
      namespace: "src",
      stream: "items",
      mode: "batch",
      input_rows: 3,
      matched_rows: 3,
      transformed_rows: 3,
      skipped_rows: 0,
      requests: 2,
      attempts: 2,
      retries: 0,
      rate_limit_hits: 0,
      status_code: 200,
      error_message: null,
      diagnostics: null,
    });
    expect(typeof history[0]?.duration_ms).toBe("number");
  });

  it("transforms records in parallel row mode and preserves record order", async () => {
    const transform = await createTransform({ name: "row-parallel-transform" });
    const bound = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "row_parallel",
        attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
        concurrency: 2,
      },
    });
    expect(bound.statusCode).toBe(200);
    await seedItems(env, 3);

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(3);
    for (const request of mockRequests) {
      expect(Array.isArray(request.body)).toBe(false);
    }
    const rows = await env.db.query<{ id: string; name: string; amount: string }>(
      "select id::text as id, name, amount::text as amount from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.name)).toEqual([
      "REDACTED-item-1-0",
      "REDACTED-item-2-0",
      "REDACTED-item-3-0",
    ]);
    expect(Number(rows.rows[0]!.amount)).toBe(3);
  });

  it("supports entire-batch payloads with batch source bindings", async () => {
    const transform = await createTransform({
      name: "row-transform",
      url: `http://127.0.0.1:${mockPort}/row-transform`,
      attributes: ["row"],
    });
    const invalid = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: { row: { source: "column", column: "missing" } },
      },
    });
    expect(invalid.statusCode).toBe(400);
    expect(invalid.body.error).toContain("not a selected");

    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: { row: { source: "batch" } },
        batchSize: 2,
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation?.attributeValues).toEqual({ row: { source: "batch" } });

    await seedItems(env, 3);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(2);
    const firstBatch = mockRequests[0]!.body as {
      row: Array<Record<string, unknown>>;
    };
    const secondBatch = mockRequests[1]!.body as {
      row: Array<Record<string, unknown>>;
    };
    expect(firstBatch.row).toHaveLength(2);
    expect(secondBatch.row).toHaveLength(1);
    expect(Object.keys(firstBatch)).toEqual(["row"]);
    expect(Object.keys(secondBatch)).toEqual(["row"]);
    const firstRow = firstBatch.row[0]!;
    expect(firstBatch.row.map((item) => item.full_name)).toEqual(["item-1-0", "item-2-0"]);
    expect(Object.keys(firstRow).sort()).toEqual(["amount", "full_name", "id"]);
    expect(Number(firstRow.amount)).toBe(1.5);

    const rows = await env.db.query<{ id: string; full_name: string; amount: string }>(
      "select id::text as id, full_name, amount::text as amount from dest.items order by id",
    );
    expect(rows.rows).toHaveLength(3);
    expect(rows.rows.map((row) => row.full_name)).toEqual([
      "ROW-item-1-0",
      "ROW-item-2-0",
      "ROW-item-3-0",
    ]);
    expect(Number(rows.rows[0]!.amount)).toBe(3);
  });

  it("supports multiple row-payload attributes with column and fixed values", async () => {
    const transform = await createTransform({
      name: "row-metadata-transform",
      url: `http://127.0.0.1:${mockPort}/row-transform`,
      attributes: ["payload", "tenant", "environment", "source_amount"],
    });
    const missingValue = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: {
          payload: { source: "batch" },
          tenant: { source: "static", value: "acme" },
          environment: { source: "static", value: { name: "prod" } },
        },
      },
    });
    expect(missingValue.statusCode).toBe(400);
    expect(missingValue.body.error).toContain("source_amount");

    const badColumn = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: {
          payload: { source: "batch" },
          tenant: { source: "static", value: "acme" },
          environment: { source: "static", value: { name: "prod" } },
          source_amount: { source: "column", column: "missing" },
        },
      },
    });
    expect(badColumn.statusCode).toBe(400);
    expect(badColumn.body.error).toContain("not a selected");

    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: {
          payload: { source: "batch" },
          tenant: { source: "static", value: "acme" },
          environment: { source: "static", value: { name: "prod" } },
          source_amount: { source: "column", column: "amount" },
        },
        batchSize: 2,
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation?.attributeValues).toEqual({
      payload: { source: "batch" },
      tenant: { source: "static", value: "acme" },
      environment: { source: "static", value: { name: "prod" } },
      source_amount: { source: "column", column: "amount" },
    });

    await seedItems(env, 2);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(1);
    const sent = mockRequests[0]!.body as Record<string, unknown>;
    expect(Object.keys(sent)).toEqual(["payload", "tenant", "environment", "source_amount"]);
    const payloadRows = sent.payload as Array<Record<string, unknown>>;
    expect(payloadRows).toHaveLength(2);
    expect(payloadRows[0]!.full_name).toBe("item-1-0");
    expect(sent.tenant).toBe("acme");
    expect(sent.environment).toEqual({ name: "prod" });
    expect(Number((sent.source_amount as unknown[])[0])).toBe(1.5);
    const rows = await env.db.query<{ full_name: string }>(
      "select full_name from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.full_name)).toEqual(["ROW-item-1-0", "ROW-item-2-0"]);

    const preview = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        transformation: {
          transformId: transform.id,
          mode: "batch",
          attributeValues: {
            payload: { source: "batch" },
            tenant: { source: "static", value: "acme" },
            environment: { source: "static", value: { name: "prod" } },
            source_amount: { source: "column", column: "amount" },
          },
        },
      },
    });
    expect(preview.statusCode).toBe(200);
    const previewBody = json<PreviewResponse>(preview);
    expect(previewBody.ok).toBe(true);
    const previewItem = previewBody.request_payload as Record<string, unknown>;
    expect(previewItem.tenant).toBe("acme");
    expect(previewItem.environment).toEqual({ name: "prod" });
    expect((previewItem.payload as unknown[]).length).toBe(1);
    expect(previewBody.destination_record?.full_name).toMatch(/^ROW-item-/);
  });

  it("sends an entire batch under one attribute with typed manual values in object batch mode", async () => {
    const transform = await createTransform({
      name: "object-batch-transform",
      url: `http://127.0.0.1:${mockPort}/batch-object-transform`,
      attributes: ["items", "keys"],
      attribute_types: { items: "array", keys: "string" },
      payload_format: "object",
    });
    const invalid = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: 42 },
        },
      },
    });
    expect(invalid.statusCode).toBe(400);
    expect(invalid.body.error).toContain("must be of type string");

    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
        batchSize: 100,
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation?.attributeValues).toEqual({
      items: { source: "batch" },
      keys: { source: "static", value: "pii" },
    });

    await seedItems(env, 2);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(1);
    const sent = mockRequests[0]!.body as {
      items: Array<Record<string, unknown>>;
      keys: string;
    };
    expect(Object.keys(sent).sort()).toEqual(["items", "keys"]);
    expect(sent.keys).toBe("pii");
    expect(sent.items).toHaveLength(2);
    expect(sent.items[0]!.full_name).toBe("item-1-0");

    const rows = await env.db.query<{ full_name: string }>(
      "select full_name from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.full_name)).toEqual(["ROW-item-1-0", "ROW-item-2-0"]);

    await seedItems(env, 1);
    const preview = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        transformation: {
          transformId: transform.id,
          mode: "batch",
          attributeValues: {
            items: { source: "batch" },
            keys: { source: "static", value: "pii" },
          },
        },
      },
    });
    expect(preview.statusCode).toBe(200);
    const previewBody = json<PreviewResponse>(preview);
    expect(previewBody.ok).toBe(true);
    expect(previewBody.request_payload).toEqual({
      items: [{ id: expect.anything(), full_name: expect.anything(), amount: expect.anything() }],
      keys: "pii",
    });
    expect(previewBody.destination_record?.full_name).toMatch(/^ROW-item-/);
  });

  it("uses a configured response attribute when the response omits request attributes", async () => {
    const transform = await createTransform({
      name: "response-attribute-transform",
      url: `http://127.0.0.1:${mockPort}/batch-object-response-attr`,
      attributes: ["items", "keys"],
      attribute_types: { items: "array", keys: "string" },
      payload_format: "object",
    });
    const invalid = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        responseAttribute: "keys",
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
      },
    });
    expect(invalid.statusCode).toBe(400);
    expect(invalid.body.error).toContain("entire batch or a destination column");

    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      transformation: {
        transformId: transform.id,
        mode: "batch",
        responseFormat: "same",
        responseAttribute: "items",
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation?.responseFormat).toBe("same");
    expect(bound.body.transformation?.responseAttribute).toBe("items");

    await seedItems(env, 2);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(1);
    expect(mockRequests[0]!.body).toEqual({
      items: [
        expect.objectContaining({ full_name: "item-1-0" }),
        expect.objectContaining({ full_name: "item-2-0" }),
      ],
      keys: "pii",
    });
    const rows = await env.db.query<{ full_name: string }>(
      "select full_name from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.full_name)).toEqual(["ROW-item-1-0", "ROW-item-2-0"]);

    await seedItems(env, 1);
    const preview = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        transformation: {
          transformId: transform.id,
          mode: "batch",
          responseFormat: "same",
          responseAttribute: "items",
          attributeValues: {
            items: { source: "batch" },
            keys: { source: "static", value: "pii" },
          },
        },
      },
    });
    expect(preview.statusCode).toBe(200);
    const previewBody = json<PreviewResponse>(preview);
    expect(previewBody.ok).toBe(true);
    expect(previewBody.destination_record?.full_name).toMatch(/^ROW-item-/);
  });

  it("persists per-binding payload format overrides and wraps batch payloads when requested", async () => {
    const transform = await createTransform({
      name: "array-batch-transform",
      url: `http://127.0.0.1:${mockPort}/row-transform`,
      attributes: ["row"],
      payload_format: "object",
    });
    const bound = await bindStream({
      write: "overwrite",
      columnRenames: { name: "full_name" },
      transformation: {
        transformId: transform.id,
        mode: "batch",
        payloadFormat: "array",
        attributeValues: { row: { source: "batch" } },
        batchSize: 2,
      },
    });
    expect(bound.statusCode).toBe(200);
    expect(bound.body.transformation?.payloadFormat).toBe("array");

    await seedItems(env, 2);
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(1);
    const sent = mockRequests[0]!.body as Array<{ row: Array<Record<string, unknown>> }>;
    expect(sent).toHaveLength(1);
    expect(sent[0]!.row).toHaveLength(2);
    expect(sent[0]!.row.map((row) => row.full_name)).toEqual(["item-1-0", "item-2-0"]);
    const rows = await env.db.query<{ full_name: string }>(
      "select full_name from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.full_name)).toEqual(["ROW-item-1-0", "ROW-item-2-0"]);

    mockRequests = [];
    await seedItems(env, 1);
    const preview = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        write: "overwrite",
        columnRenames: { name: "full_name" },
        transformation: {
          transformId: transform.id,
          mode: "batch",
          payloadFormat: "array",
          attributeValues: { row: { source: "batch" } },
        },
      },
    });
    expect(preview.statusCode).toBe(200);
    const previewBody = json<PreviewResponse>(preview);
    expect(previewBody.ok).toBe(true);
    expect(Array.isArray(previewBody.request_payload)).toBe(true);
    const previewBatch = (previewBody.request_payload as Array<{ row: unknown[] }>)[0]!;
    expect(previewBatch.row).toHaveLength(1);
    expect(previewBody.destination_record?.full_name).toMatch(/^ROW-item-/);
  });

  it("previews a transformation using a random source record without writing to destination", async () => {
    const transform = await createTransform({
      name: "row-preview",
      url: `http://127.0.0.1:${mockPort}/row-transform`,
      attributes: ["row"],
    });
    await seedItems(env, 4);
    const beforeCount = await destinationItemCount();
    const preview = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        read: "full_refresh",
        write: "overwrite",
        cursor: null,
        primaryKeys: ["id"],
        selectedFields: ["id", "name", "amount"],
        columnRenames: { name: "full_name" },
        hashedFields: [],
        transformation: {
          transformId: transform.id,
          mode: "batch",
          attributeValues: { row: { source: "batch" } },
        },
      },
    });
    expect(preview.statusCode).toBe(200);
    const body = json<PreviewResponse>(preview);
    expect(body.ok).toBe(true);
    expect(body.skipped).toBe(false);
    expect(body.status_code).toBe(200);
    expect(body.source_record?.name).toMatch(/^item-\d+-0$/);
    expect(Array.isArray(body.request_payload)).toBe(false);
    const wrapped = body.request_payload as { row: Array<Record<string, unknown>> };
    expect(Object.keys(wrapped)).toEqual(["row"]);
    expect(wrapped.row).toHaveLength(1);
    const sentRow = wrapped.row[0]!;
    expect(Object.keys(sentRow).sort()).toEqual(["amount", "full_name", "id"]);
    expect(String(sentRow.full_name)).toMatch(/^item-\d+-0$/);
    expect(body.destination_record?.full_name).toBe(`ROW-${String(sentRow.full_name)}`);
    expect(Number(body.destination_record?.amount)).toBe(Number(sentRow.amount) * 2);
    expect(mockRequests).toHaveLength(1);
    expect(await destinationItemCount()).toBe(beforeCount);

    const invalid = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        transformation: {
          transformId: transform.id,
          mode: "batch",
          attributeValues: { row: { source: "column", column: "missing" } },
        },
      },
    });
    expect(invalid.statusCode).toBe(400);

    mockRequests = [];
    const mappedTransform = await createTransform({ name: "mapped-preview" });
    const sourcePreview = await api.inject({
      method: "POST",
      url: `/api/sources/${sourceId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        read: "full_refresh",
        write: "overwrite",
        cursor: null,
        primaryKeys: ["id"],
        selectedFields: ["id", "name", "amount"],
        columnRenames: { name: "full_name" },
        hashedFields: ["name"],
        transformation: {
          transformId: mappedTransform.id,
          mode: "batch",
          attributeValues: columnBindings({ display_name: "full_name", amount: "amount" }),
        },
      },
    });
    expect(sourcePreview.statusCode).toBe(200);
    const mappedBody = json<PreviewResponse>(sourcePreview);
    expect(mappedBody.ok).toBe(true);
    const sentMapped = mappedBody.request_payload as {
      display_name: string[];
      amount: unknown[];
    };
    expect(String(sentMapped.display_name[0])).toMatch(/^item-\d+-0$/);
    const expectedHash = createHmac("sha256", env.workspace.id)
      .update(`REDACTED-${String(sentMapped.display_name[0])}`)
      .digest("hex");
    expect(mappedBody.destination_record?.full_name).toBe(expectedHash);
    expect(Number(mappedBody.destination_record?.amount)).toBe(Number(sentMapped.amount[0]) * 2);
    expect(await destinationItemCount()).toBe(beforeCount);

    mockMode = "error";
    const failedPreview = await api.inject({
      method: "POST",
      url: `/api/sources/${sourceId}/streams/src/items/transformation/preview`,
      headers: authHeaders(),
      payload: {
        transformation: {
          transformId: transform.id,
          mode: "batch",
          attributeValues: { row: { source: "batch" } },
        },
      },
    });
    expect(failedPreview.statusCode).toBe(200);
    const failedPreviewBody = json<PreviewResponse>(failedPreview);
    expect(failedPreviewBody.ok).toBe(false);
    expect(failedPreviewBody.error).toContain("HTTP 500");
    expect(failedPreviewBody.status_code).toBe(500);
    expect(failedPreviewBody.diagnostics?.status_code).toBe(500);
    expect(failedPreviewBody.diagnostics?.request_id).toBe("req-test-500");
    expect(failedPreviewBody.diagnostics?.request_body).toContain('"row"');
    expect(failedPreviewBody.diagnostics?.request_body_truncated).toBe(false);
    expect(failedPreviewBody.diagnostics?.response_body).toContain("upstream failure");
    expect(failedPreviewBody.diagnostics?.response_body).not.toContain("s3cr3t-token");
    mockMode = "ok";
  });

  it("records retries, rate limits, and redacted failure diagnostics in execution history", async () => {
    const retryTransform = await createTransform({ name: "retry-history", max_attempts: 2 });
    expect(
      (
        await bindStream({
          write: "overwrite",
          transformation: {
            transformId: retryTransform.id,
            mode: "batch",
            attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
          },
        })
      ).statusCode,
    ).toBe(200);
    mockRateLimitRemaining = 1;
    await seedItems(env, 2);

    const retryResult = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(retryResult.status).toBe("succeeded");
    expect(mockRequests).toHaveLength(2);

    const retryHistoryResponse = await api.inject({
      method: "GET",
      url: `/api/transformations/${retryTransform.id}/executions`,
      headers: authHeaders(),
    });
    expect(retryHistoryResponse.statusCode).toBe(200);
    const retryExecutions = json<{ executions: Array<Record<string, unknown>> }>(
      retryHistoryResponse,
    ).executions;
    expect(retryExecutions).toHaveLength(1);
    expect(retryExecutions[0]).toMatchObject({
      status: "succeeded",
      input_rows: 2,
      matched_rows: 2,
      transformed_rows: 2,
      skipped_rows: 0,
      requests: 1,
      attempts: 2,
      retries: 1,
      rate_limit_hits: 1,
      status_code: 200,
      error_message: null,
      diagnostics: null,
    });

    mockRateLimitRemaining = 0;
    mockMode = "error";
    mockRequests = [];
    await env.db.query("delete from src.items");
    const failingTransform = await createTransform({
      name: "failure-history",
      headers: { Authorization: "secret://transform-token" },
    });
    expect(
      (
        await bindStream({
          write: "overwrite",
          transformation: {
            transformId: failingTransform.id,
            mode: "batch",
            attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
          },
        })
      ).statusCode,
    ).toBe(200);
    await seedItems(env, 2);

    const failResult = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(failResult.status).toBe("failed");
    expect(failResult.message).toContain("HTTP 500");

    const failHistoryResponse = await api.inject({
      method: "GET",
      url: `/api/transformations/${failingTransform.id}/executions`,
      headers: authHeaders(),
    });
    expect(failHistoryResponse.statusCode).toBe(200);
    const failExecutions = json<{ executions: Array<Record<string, unknown>> }>(
      failHistoryResponse,
    ).executions;
    expect(failExecutions).toHaveLength(1);
    expect(failExecutions[0]).toMatchObject({
      status: "failed",
      input_rows: 2,
      matched_rows: 2,
      transformed_rows: 0,
      skipped_rows: 0,
      requests: 1,
      attempts: 1,
      retries: 0,
      rate_limit_hits: 0,
      status_code: 500,
    });
    expect(String(failExecutions[0]?.error_message)).toContain("HTTP 500");
    const diagnostics = failExecutions[0]?.diagnostics as DiagnosticsResponse;
    expect(diagnostics.failure_kind).toBe("http");
    expect(diagnostics.status_code).toBe(500);
    expect(diagnostics.request_id).toBe("req-test-500");
    expect(diagnostics.request_body).toContain("display_name");
    expect(diagnostics.response_body).toContain("upstream failure");
    expect(diagnostics.response_body).not.toContain("s3cr3t-token");
    expect(JSON.stringify(failExecutions[0])).not.toContain("s3cr3t-token");
    mockMode = "ok";
  });

  it("fails closed when the external API rejects the request", async () => {
    const transform = await createTransform({ name: "reject-transform" });
    const bound = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
      },
    });
    expect(bound.statusCode).toBe(200);
    mockMode = "reject";
    mockRequests = [];
    await seedItems(env, 2);

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("failed");
    expect(result.errorClass).toBe("config");
    expect(result.message).toContain("HTTP 400");

    const rows = await env.db.query<{ n: string }>("select count(*)::text as n from dest.items");
    expect(Number(rows.rows[0]?.n ?? 0)).toBe(0);
  });

  it("runs payload transformations during partial-stream manual syncs", async () => {
    const transform = await createTransform({ name: "partial-sync-transform" });
    const bound = await bindStream({
      write: "overwrite",
      transformation: {
        transformId: transform.id,
        mode: "batch",
        attributeValues: columnBindings({ display_name: "name", amount: "amount" }),
      },
    });
    expect(bound.statusCode).toBe(200);
    await seedItems(env, 2);
    await env.db.query("delete from stream_configs where connection_id = $1 and stream = 'other_items'", [
      connectionId,
    ]);
    await env.db.query(
      `insert into stream_configs (
         connection_id, namespace, stream, selected, read_mode, write_mode, cursor_field,
         primary_keys, selected_fields, schema, is_resumable, column_renames, hashed_fields, delete_mode
       )
       select connection_id, namespace, 'other_items', true, read_mode, write_mode, cursor_field,
              primary_keys, selected_fields, schema, is_resumable, column_renames, hashed_fields, delete_mode
         from stream_configs
        where connection_id = $1 and namespace = 'src' and stream = 'items'`,
      [connectionId],
    );
    const logs: Array<{ level: string; message: string }> = [];
    try {
      const result = await runSync(
        {
          db: env.db,
          secretBox: env.secretBox,
          batchSize: 1000,
          piiSalt: env.workspace.id,
          logger: (level, message) => logs.push({ level, message }),
        },
        {
          ...fakeJob(connectionId, env.workspace.id),
          streams: [{ namespace: "src", stream: "items" }],
        },
        new AbortController().signal,
      );
      expect(result.status).toBe("succeeded");
      expect(result.records).toBe(2);
      expect(mockRequests).toHaveLength(1);
      expect(
        logs.some(
          (entry) =>
            entry.level === "INFO" &&
            entry.message.includes('payload transformation "partial-sync-transform" applied to 2 records'),
        ),
      ).toBe(true);
      expect(
        logs.some(
          (entry) =>
            entry.level === "WARN" && entry.message.includes("post-load SQL transforms skipped"),
        ),
      ).toBe(false);
      const rows = await env.db.query<{ name: string; amount: string }>(
        "select name, amount::text as amount from dest.items order by id",
      );
      expect(rows.rows.map((row) => row.name)).toEqual(["REDACTED-item-1-0", "REDACTED-item-2-0"]);
      expect(rows.rows.map((row) => Number(row.amount))).toEqual([3, 6]);
    } finally {
      await env.db.query("delete from stream_configs where connection_id = $1 and stream = 'other_items'", [
        connectionId,
      ]);
    }
  });

  it("prunes expired transformation execution history", async () => {
    const transform = await createTransform({ name: "prune-history" });
    const input = {
      workspaceId: env.workspace.id,
      connectionId,
      jobId: null,
      transformId: transform.id,
      transformName: transform.name,
      namespace: "src",
      stream: "items",
      mode: "batch" as const,
      status: "succeeded" as const,
      jobAttempt: 1,
      inputRows: 1,
      matchedRows: 1,
      transformedRows: 1,
      skippedRows: 0,
      requests: 1,
      attempts: 1,
      retries: 0,
      rateLimitHits: 0,
      statusCode: 200,
      durationMs: 5,
      errorMessage: null,
      diagnostics: null,
    };
    await recordPayloadTransformExecution(env.db, input);
    await recordPayloadTransformExecution(env.db, input);
    const created = await listPayloadTransformExecutions(env.db, env.workspace.id, {
      transformId: transform.id,
    });
    expect(created).toHaveLength(2);
    const old = created[0]!;
    await env.db.query(
      "update payload_transform_executions set created_at = now() - interval '31 days' where id = $1",
      [old.id],
    );
    expect(await deletePayloadTransformExecutionsBefore(env.db, 0)).toBe(0);
    expect(await deletePayloadTransformExecutionsBefore(env.db, 30)).toBe(1);
    const remaining = await listPayloadTransformExecutions(env.db, env.workspace.id, {
      transformId: transform.id,
    });
    expect(remaining.map((row) => row.id)).not.toContain(old.id);
    expect(remaining).toHaveLength(1);
  });
});
