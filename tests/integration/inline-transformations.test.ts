import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, fakeJob, seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";

const ADMIN_TOKEN = "inline-transform-admin-token";

interface InlineTransformResponse {
  transformation: {
    id: string;
    name: string;
    kind: string;
    url: string;
    headers: Record<string, string>;
    script_source: string | null;
    attributes: string[];
    attribute_types: Record<string, string>;
    payload_format: string;
    enabled: boolean;
  };
}

let env: TestEnv;
let api: FastifyInstance;
let sourceId: string;
let destinationId: string;
let connectionId: string;

function authHeaders(): Record<string, string> {
  return { authorization: `Bearer ${ADMIN_TOKEN}` };
}

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

const BATCH_SCRIPT = `
export default function transform(input: { items: Array<Record<string, unknown>>; keys: string }) {
  return {
    items: input.items.map((row) => ({
      ...row,
      name: \`INLINE-\${String(row.name)}\`,
    })),
    keys: input.keys,
  };
}
`;

async function createInline(
  overrides: Record<string, unknown> = {},
): Promise<InlineTransformResponse["transformation"]> {
  const response = await api.inject({
    method: "POST",
    url: "/api/transformations",
    headers: authHeaders(),
    payload: {
      name: `inline-${Math.random().toString(36).slice(2, 8)}`,
      kind: "inline_ts",
      attributes: ["items", "keys"],
      attribute_types: { items: "array", keys: "string" },
      payload_format: "object",
      timeout_ms: 1000,
      max_concurrency: 1,
      script_source: BATCH_SCRIPT,
      ...overrides,
    },
  });
  expect(response.statusCode).toBe(201);
  return json<InlineTransformResponse>(response).transformation;
}

async function bindBatch(transformId: string): Promise<void> {
  const response = await api.inject({
    method: "PATCH",
    url: `/api/connections/${connectionId}/streams/src/items`,
    headers: authHeaders(),
    payload: {
      write: "overwrite",
      transformation: {
        transformId,
        mode: "batch",
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
        batchSize: 2,
      },
    },
  });
  expect(response.statusCode).toBe(200);
}

describe("inline TypeScript transformations", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    destinationId = endpoints.destination.id;
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "inline-pipeline",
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
  });

  it("validates inline sources, runs test payloads, and supports updates", async () => {
    const missingSource = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: { name: "no-source", kind: "inline_ts", attributes: ["name"] },
    });
    expect(missingSource.statusCode).toBe(400);
    expect(missingSource.body).toContain("script");

    const invalidSyntax = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: {
        name: "bad-syntax",
        kind: "inline_ts",
        attributes: ["name"],
        script_source: "export default function (",
      },
    });
    expect(invalidSyntax.statusCode).toBe(400);

    const unsupportedImport = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: {
        name: "bad-import",
        kind: "inline_ts",
        attributes: ["name"],
        script_source: "import fs from 'node:fs'; export default (input) => input;",
      },
    });
    expect(unsupportedImport.statusCode).toBe(400);
    expect(unsupportedImport.body).toContain("imports");

    const topLevelThrow = await api.inject({
      method: "POST",
      url: "/api/transformations",
      headers: authHeaders(),
      payload: {
        name: "bad-top-level",
        kind: "inline_ts",
        attributes: ["name"],
        script_source:
          "throw new Error('top-level'); export default function transform(input) { return input; }",
      },
    });
    expect(topLevelThrow.statusCode).toBe(400);
    expect(topLevelThrow.body).toContain("validation failed");

    const imported = await createInline({
      name: "date-format",
      attributes: ["year", "month", "day", "formatted"],
      attribute_types: {
        year: "number",
        month: "number",
        day: "number",
        formatted: "string",
      },
      script_source: `
        import { format } from "date-fns";
        export default function transform(input: { year: number; month: number; day: number }) {
          const date = new Date(input.year, input.month - 1, input.day, 12);
          return { ...input, formatted: format(date, "yyyy-MM-dd") };
        }
      `,
    });
    const importedTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${imported.id}/test`,
      headers: authHeaders(),
      payload: {
        mode: "row",
        payload: { year: 2020, month: 1, day: 2, formatted: "" },
      },
    });
    expect(importedTest.statusCode).toBe(200);
    expect(json<{ ok: boolean; response: unknown }>(importedTest)).toMatchObject({
      ok: true,
      response: { year: 2020, month: 1, day: 2, formatted: "2020-01-02" },
    });

    const transform = await createInline({
      name: "name-prefix",
      attributes: ["name"],
      attribute_types: { name: "string" },
      script_source:
        "export default function transform(input: { name: string }) { return { name: 'X-' + input.name }; }",
    });
    expect(transform.kind).toBe("inline_ts");
    expect(transform.url).toBe("");
    expect(transform.headers).toEqual({});
    expect(transform.script_source).toContain("function transform");

    const rowTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${transform.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { name: "Alice" } },
    });
    expect(rowTest.statusCode).toBe(200);
    const rowResult = json<{
      ok: boolean;
      status_code: number | null;
      duration_ms: number;
      response: unknown;
    }>(rowTest);
    expect(rowResult).toEqual({
      ok: true,
      status_code: null,
      duration_ms: expect.any(Number),
      response: { name: "X-Alice" },
    });

    const patched = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: {
        kind: "inline_ts",
        url: "",
        script_source: "export default function transform(input) { return input; }",
      },
    });
    expect(patched.statusCode).toBe(200);
    expect(json<InlineTransformResponse>(patched).transformation.script_source).toContain(
      "return input",
    );

    const passthroughTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${transform.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { name: "Alice" } },
    });
    expect(passthroughTest.statusCode).toBe(200);
    expect(json<{ ok: boolean; response: unknown }>(passthroughTest)).toMatchObject({
      ok: true,
      response: { name: "Alice" },
    });

    const patchThrow = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: {
        script_source: "export default function transform() { throw new Error('test boom'); }",
      },
    });
    expect(patchThrow.statusCode).toBe(200);

    const failingTest = await api.inject({
      method: "POST",
      url: `/api/transformations/${transform.id}/test`,
      headers: authHeaders(),
      payload: { mode: "row", payload: { name: "Alice" } },
    });
    expect(failingTest.statusCode).toBe(200);
    const failingResult = json<{
      ok: boolean;
      status_code: number | null;
      error: string;
      diagnostics?: {
        failure_kind: string;
        endpoint: string;
        request_body: string | null;
        cause: string | null;
      };
    }>(failingTest);
    expect(failingResult.ok).toBe(false);
    expect(failingResult.status_code).toBeNull();
    expect(failingResult.error).toContain("test boom");
    expect(failingResult.diagnostics?.failure_kind).toBe("script");
    expect(failingResult.diagnostics?.endpoint).toBe("inline:name-prefix");
    expect(failingResult.diagnostics?.request_body).toContain("Alice");
    expect(failingResult.diagnostics?.cause).toContain("test boom");

    const converted = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { kind: "http", url: "https://example.test/transform" },
    });
    expect(converted.statusCode).toBe(200);
    expect(json<InlineTransformResponse>(converted).transformation).toMatchObject({
      kind: "http",
      url: "https://example.test/transform",
      script_source: null,
    });

    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
    });
    expect(deleted.statusCode).toBe(204);
  });

  it("runs inline scripts during sync, previews destination rows, and records history", async () => {
    const transform = await createInline();
    await bindBatch(transform.id);
    await seedItems(env, 3);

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
        columnRenames: {},
        hashedFields: [],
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
    const previewBody = json<{
      ok: boolean;
      status_code: number | null;
      destination_record?: { name?: string };
      request_payload?: { keys?: string; items?: unknown[] };
    }>(preview);
    expect(previewBody.ok).toBe(true);
    expect(previewBody.status_code).toBeNull();
    expect(previewBody.request_payload?.keys).toBe("pii");
    expect(previewBody.destination_record?.name).toMatch(/^INLINE-/);

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(3);

    const rows = await env.db.query<{ name: string }>(
      "select name from dest.items order by id",
    );
    expect(rows.rows.map((row) => row.name)).toEqual([
      "INLINE-item-1-0",
      "INLINE-item-2-0",
      "INLINE-item-3-0",
    ]);

    const historyResponse = await api.inject({
      method: "GET",
      url: `/api/transformations/${transform.id}/executions`,
      headers: authHeaders(),
    });
    expect(historyResponse.statusCode).toBe(200);
    const executions = json<{ executions: Array<Record<string, unknown>> }>(
      historyResponse,
    ).executions;
    expect(executions).toHaveLength(1);
    expect(executions[0]).toMatchObject({
      status: "succeeded",
      input_rows: 3,
      matched_rows: 3,
      transformed_rows: 3,
      requests: 2,
      attempts: 2,
      retries: 0,
      status_code: null,
      error_message: null,
      diagnostics: null,
    });
  });

  it("fails closed and records redacted inline script diagnostics", async () => {
    const transform = await createInline({
      name: "inline-failure",
      script_source: `
        export default function transform() {
          throw new Error("boom from script");
        }
      `,
    });
    await bindBatch(transform.id);
    await seedItems(env, 2);

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 1000, piiSalt: env.workspace.id },
      fakeJob(connectionId, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("failed");
    expect(result.message).toContain("boom from script");

    const destExists = await env.db.query<{ present: boolean }>(
      "select to_regclass('dest.items') is not null as present",
    );
    if (destExists.rows[0]?.present) {
      const rows = await env.db.query<{ n: string }>("select count(*)::text as n from dest.items");
      expect(Number(rows.rows[0]?.n ?? 0)).toBe(0);
    }

    const historyResponse = await api.inject({
      method: "GET",
      url: `/api/transformations/${transform.id}/executions`,
      headers: authHeaders(),
    });
    const executions = json<{ executions: Array<Record<string, unknown>> }>(
      historyResponse,
    ).executions;
    expect(executions).toHaveLength(1);
    expect(executions[0]).toMatchObject({
      status: "failed",
      status_code: null,
      input_rows: 2,
      matched_rows: 2,
      transformed_rows: 0,
      requests: 1,
      attempts: 1,
    });
    expect(String(executions[0]?.error_message)).toContain("boom from script");
    const diagnostics = executions[0]?.diagnostics as {
      failure_kind: string;
      endpoint: string;
      request_body: string | null;
      status_code: number | null;
      cause: string | null;
    };
    expect(diagnostics.failure_kind).toBe("script");
    expect(diagnostics.endpoint).toBe("inline:inline-failure");
    expect(diagnostics.status_code).toBeNull();
    expect(diagnostics.request_body).toContain("item-1-0");
    expect(diagnostics.request_body).toContain('"keys":"pii"');
    expect(diagnostics.cause).toContain("boom from script");
  });

  it("blocks changing a bound transformation kind but allows script updates", async () => {
    const transform = await createInline();
    await bindBatch(transform.id);

    const changeKind = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { kind: "http", url: "https://example.test/transform" },
    });
    expect(changeKind.statusCode).toBe(409);

    const updateScript = await api.inject({
      method: "PATCH",
      url: `/api/transformations/${transform.id}`,
      headers: authHeaders(),
      payload: { script_source: BATCH_SCRIPT.replace("INLINE-", "UPDATED-") },
    });
    expect(updateScript.statusCode).toBe(200);
    expect(json<InlineTransformResponse>(updateScript).transformation.script_source).toContain(
      "UPDATED-",
    );
  });
});
