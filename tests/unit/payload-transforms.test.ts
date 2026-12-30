import { createHmac } from "node:crypto";
import { beforeEach, describe, expect, it } from "bun:test";
import {
  destinationColumnNames,
  validateIdempotencyHeader,
  validateTransformAttributes,
  validateTransformBinding,
  validateTransformHeaders,
  validateTransformRequestShape,
  validateTransformResponseShape,
} from "../../src/core/payload-transforms.ts";
import type { PayloadTransformRow, StreamTransformationRow } from "../../src/db/payload-transform-repo.ts";
import {
  TransformRequestError,
  applyRecordTransformation,
  previewTransformRecord,
  resetTransformLimits,
  testTransformPayload,
  type TransformRuntime,
} from "../../src/runtime/payload-transforms.ts";
import {
  previewStreamTransformation,
  sampleSourceRecord,
} from "../../src/runtime/payload-transform-preview.ts";
import { ConnectorError, CancelledError } from "../../src/core/errors.ts";
import type {
  ConfiguredStream,
  RecordMessage,
  SourceConnector,
} from "../../src/core/types.ts";

function definition(overrides: Partial<PayloadTransformRow> = {}): PayloadTransformRow {
  return {
    id: "11111111-1111-4111-8111-111111111111",
    workspace_id: "22222222-2222-4222-8222-222222222222",
    name: "redact",
    description: null,
    kind: "http",
    url: "https://api.example.test/transform",
    headers: {},
    script_source: null,
    attributes: ["email", "phone"],
    attribute_types: {},
    payload_format: "object",
    timeout_ms: 5000,
    max_attempts: 3,
    max_concurrency: 4,
    rate_limit_per_minute: null,
    idempotency_header: "Idempotency-Key",
    allow_private_network: true,
    enabled: true,
    created_by: null,
    created_at: new Date(),
    updated_at: new Date(),
    ...overrides,
  };
}

function binding(overrides: Partial<StreamTransformationRow> = {}): StreamTransformationRow {
  return {
    connection_id: "33333333-3333-4333-8333-333333333333",
    namespace: "src",
    stream: "users",
    transform_id: "11111111-1111-4111-8111-111111111111",
    mode: "batch",
    payload_format: null,
    response_format: "same",
    response_attribute: null,
    attribute_values: {
      email: { source: "column", column: "email" },
      phone: { source: "column", column: "phone_number" },
    },
    batch_size: 100,
    max_bytes: 1_048_576,
    concurrency: 4,
    created_at: new Date(),
    updated_at: new Date(),
    ...overrides,
  };
}

function record(index: number, data: Record<string, unknown>, meta?: Record<string, unknown>): RecordMessage {
  return {
    stream: "users",
    namespace: "src",
    data: data as RecordMessage["data"],
    emittedAt: new Date(0).toISOString(),
    ...(meta ? { meta: meta as RecordMessage["meta"] } : {}),
  };
}

function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

const lookup = (name: string): string | null => (name === "api-token" ? "top-secret-token" : null);

function configuredStream(overrides: Partial<ConfiguredStream> = {}): ConfiguredStream {
  return {
    name: "users",
    namespace: "src",
    jsonSchema: {
      type: "object",
      properties: { id: { type: "integer" }, name: { type: "string" } },
    },
    primaryKey: [],
    cursor: null,
    selectedFields: ["id", "name"],
    columnRenames: {},
    isResumable: false,
    syncMode: { read: "full_refresh", write: "append" },
    ...overrides,
  };
}

function sourceConnector(read: SourceConnector["read"], readModes = ["full_refresh"]): SourceConnector {
  return {
    spec: {
      name: "test-source",
      actorType: "source",
      version: "0.1.0",
      protocolVersion: "0.1",
      connectionSpecification: {},
      capabilities: { readModes: readModes as Array<"full_refresh" | "incremental" | "cdc"> },
    },
    check: async () => ({ status: "SUCCEEDED", message: "ok" }),
    discover: async () => ({ streams: [] }),
    read,
  };
}

describe("payload transform validation", () => {
  it("validates attributes, types, headers, and idempotency header names", () => {
    expect(() => validateTransformAttributes(["email", "phone_number"])).not.toThrow();
    expect(() =>
      validateTransformAttributes(["email", "phone_number"], { email: "string", phone_number: "any" }),
    ).not.toThrow();
    expect(() => validateTransformAttributes([])).toThrow(ConnectorError);
    expect(() => validateTransformAttributes(["email", "email"])).toThrow(/duplicate/);
    expect(() => validateTransformAttributes(["bad attribute"])).toThrow(/invalid/);
    expect(() =>
      validateTransformAttributes(["email"], { missing: "string" }),
    ).toThrow(/not declared/);
    expect(() =>
      validateTransformAttributes(["email"], { email: "date" as never }),
    ).toThrow(/invalid type/);
    expect(() => validateTransformHeaders({ Authorization: "Bearer x" })).not.toThrow();
    expect(() => validateTransformHeaders({ "Content-Type": "text/plain" })).toThrow(/managed/);
    expect(() => validateTransformHeaders({ "bad header": "x" })).toThrow(/invalid/);
    expect(() => validateIdempotencyHeader("Idempotency-Key")).not.toThrow();
    expect(() => validateIdempotencyHeader("")).not.toThrow();
    expect(() => validateIdempotencyHeader("bad header")).toThrow(/idempotency_header/);
  });

  it("computes destination columns from selected source columns and renames", () => {
    expect(
      destinationColumnNames({
        selectedFields: ["email", "phone", "name"],
        columnRenames: { phone: "phone_number" },
        schema: { properties: { email: {}, phone: {}, name: {}, skipped: {} } },
      }),
    ).toEqual(["email", "phone_number", "name"]);
  });

  it("validates per-attribute source bindings, row, batch, columns, and fixed values", () => {
    const attributes = ["items", "keys", "tenant", "duplicate", "payload"];
    const columns = ["email", "phone_number"];
    const base = {
      mode: "batch" as const,
      destinationColumns: columns,
      payloadFormat: "object" as const,
      attributeTypes: {
        items: "array" as const,
        keys: "string" as const,
        tenant: "array" as const,
        duplicate: "array" as const,
        payload: "any" as const,
      },
    };
    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
          tenant: { source: "column", column: "email" },
          duplicate: { source: "column", column: "email" },
          payload: { source: "batch" },
        },
      }),
    ).not.toThrow();

    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: { items: { source: "batch" } },
      }),
    ).toThrow(/missing a value/);
    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
          tenant: { source: "static", value: 1 },
          duplicate: { source: "static", value: "x" },
          payload: { source: "batch" },
        },
      }),
    ).toThrow(/must be of type array/);
    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
          tenant: { source: "column", column: "missing" },
          duplicate: { source: "static", value: "x" },
          payload: { source: "batch" },
        },
      }),
    ).toThrow(/not a selected/);
    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
          tenant: { source: "static", value: "acme" },
          duplicate: { source: "static", value: "x" },
          payload: { source: "batch" },
          extra: { source: "static", value: 1 as never },
        },
      }),
    ).toThrow(/not declared/);
    expect(() =>
      validateTransformBinding(attributes, {
        ...base,
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
          tenant: { source: "static", value: [] },
          duplicate: { source: "static", value: [] },
          payload: { source: "static", value: undefined as never },
        },
      }),
    ).toThrow(/valid JSON/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        mode: "batch",
        destinationColumns: columns,
        payloadFormat: "object",
        attributeTypes: { items: "array", keys: "string" },
        attributeValues: {
          items: { source: "row" },
          keys: { source: "static", value: "pii" },
        },
      }),
    ).toThrow(/cannot receive the entire row in per-batch mode/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        mode: "row",
        destinationColumns: columns,
        payloadFormat: "object",
        attributeTypes: { items: "array", keys: "string" },
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
      }),
    ).toThrow(/only receive the entire batch in per-batch mode/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        mode: "row",
        destinationColumns: columns,
        payloadFormat: "object",
        attributeTypes: { items: "array", keys: "string" },
        attributeValues: {
          items: { source: "row" },
          keys: { source: "static", value: "pii" },
        },
      }),
    ).toThrow(/must be type object/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        mode: "batch",
        destinationColumns: columns,
        payloadFormat: "array",
        attributeTypes: { items: "array", keys: "string" },
        attributeValues: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
      }),
    ).not.toThrow();
  });

  it("validates response format and response attribute configuration", () => {
    const base = {
      mode: "batch" as const,
      destinationColumns: ["email"],
      payloadFormat: "object" as const,
      attributeTypes: { items: "array" as const, keys: "string" as const },
      attributeValues: {
        items: { source: "batch" as const },
        keys: { source: "static" as const, value: "pii" },
      },
    };
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        ...base,
        responseFormat: "object",
        responseAttribute: "items",
      }),
    ).not.toThrow();
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        ...base,
        responseFormat: "array",
        responseAttribute: null,
      }),
    ).not.toThrow();
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        ...base,
        responseAttribute: "missing",
      }),
    ).toThrow(/not declared/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        ...base,
        responseAttribute: "keys",
      }),
    ).toThrow(/entire batch or a destination column/);
    expect(() =>
      validateTransformBinding(["items", "keys"], {
        mode: "row",
        destinationColumns: ["email"],
        payloadFormat: "object",
        attributeTypes: { items: "object", keys: "string" },
        attributeValues: {
          items: { source: "row" },
          keys: { source: "static", value: "pii" },
        },
        responseAttribute: "keys",
      }),
    ).toThrow(/entire row or a destination column/);
  });

  it("validates request payloads by format and attribute type", () => {
    const attributes = ["items", "keys"];
    const types = { items: "array" as const, keys: "string" as const };
    expect(() =>
      validateTransformRequestShape("object", "batch", { items: [{ id: 1 }], keys: "pii" }, attributes, types),
    ).not.toThrow();
    expect(() =>
      validateTransformRequestShape("object", "batch", { items: [{ id: 1 }], keys: 1 }, attributes, types),
    ).toThrow(/must be of type string/);
    expect(() =>
      validateTransformRequestShape("object", "row", { items: "x", keys: "pii" }, attributes, types),
    ).toThrow(/must be of type array/);
    expect(() =>
      validateTransformRequestShape("auto", "row", { items: [], keys: "pii" }, attributes, types),
    ).not.toThrow();
    expect(() =>
      validateTransformRequestShape("auto", "batch", { items: [], keys: "pii" }, attributes, types),
    ).not.toThrow();
    expect(() =>
      validateTransformRequestShape("array", "batch", [{ items: [], keys: "pii" }], attributes, types),
    ).not.toThrow();
    expect(() =>
      validateTransformRequestShape("array", "batch", [], attributes, types),
    ).toThrow(/non-empty/);
    expect(() =>
      validateTransformRequestShape("array", "batch", { items: [], keys: "pii" }, attributes, types),
    ).toThrow(/non-empty/);
  });

  it("requires responses to mirror wrapper keys, nested row keys, and array lengths", () => {
    const request = {
      items: [{ id: 1, name: "A" }, { id: 2, name: "B" }],
      keys: "pii",
    };
    expect(() =>
      validateTransformResponseShape(
        { items: [{ id: 1, name: "X" }, { id: 2, name: "Y" }], keys: "pii" },
        request,
      ),
    ).not.toThrow();
    expect(() =>
      validateTransformResponseShape(
        { items: [{ id: 1 }, { id: 2, name: "Y" }], keys: "pii" },
        request,
      ),
    ).toThrow(/missing attribute "name"/);
    expect(() =>
      validateTransformResponseShape(
        { items: [{ id: 1, name: "X", extra: 1 }, { id: 2, name: "Y" }], keys: "pii" },
        request,
      ),
    ).toThrow(/undeclared attribute "extra"/);
    expect(() =>
      validateTransformResponseShape({ items: [{ id: 1, name: "X" }], keys: "pii" }, request),
    ).toThrow(/rows/);
    expect(() =>
      validateTransformResponseShape({ items: "not-array", keys: "pii" }, request),
    ).toThrow(/array/);
    expect(() =>
      validateTransformResponseShape(
        [{ items: [], keys: "pii" }, { items: [], keys: "pii" }],
        [{ items: [], keys: "pii" }],
      ),
    ).toThrow(/rows/);
  });
});

describe("payload transform executor", () => {
  beforeEach(() => {
    resetTransformLimits();
  });

  function runtime(
    defOverrides: Partial<PayloadTransformRow> = {},
    bindingOverrides: Partial<StreamTransformationRow> = {},
  ): TransformRuntime {
    return { definition: definition(defOverrides), binding: binding(bindingOverrides) };
  }

  it("sends one batch object, replaces mapped columns, and preserves everything else", async () => {
    const calls: Array<{ url: string; body: unknown; headers: Record<string, string> }> = [];
    const fakeFetch = async (url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as { email: Array<string | null>; phone: string[] };
      calls.push({
        url: String(url),
        body,
        headers: init?.headers as Record<string, string>,
      });
      return jsonResponse({
        email: body.email.map(() => "redacted"),
        phone: body.phone.map((value) => String(value).slice(-4)),
      });
    };
    const records = [
      record(0, { id: 1, email: "a@example.test", phone_number: "5551234", name: "A" }),
      record(1, { id: 2, email: null, phone_number: "5559999", name: "B" }),
    ];
    const result = await applyRecordTransformation(runtime(), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.body).toEqual({
      email: ["a@example.test", null],
      phone: ["5551234", "5559999"],
    });
    expect(calls[0]!.url).toBe("https://api.example.test/transform");
    expect(calls[0]!.headers["content-type"]).toBe("application/json");
    expect(calls[0]!.headers["Idempotency-Key"]).toMatch(/^[0-9a-f]{64}$/);
    expect(result[0]!.data).toEqual({ id: 1, email: "redacted", phone_number: "1234", name: "A" });
    expect(result[1]!.data).toEqual({ id: 2, email: "redacted", phone_number: "9999", name: "B" });
    expect(records[0]!.data.email).toBe("a@example.test");
  });

  it("uses the configured response attribute instead of requiring every request attribute", async () => {
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const request = JSON.parse(String(init?.body)) as {
        items: Array<Record<string, unknown>>;
        keys: string;
      };
      expect(request.keys).toBe("pii");
      return jsonResponse({
        ok: true,
        items: request.items.map((row) => ({ ...row, name: `REDACTED-${String(row.name)}` })),
      });
    };
    const records = [
      record(0, { id: 1, name: "A" }),
      record(1, { id: 2, name: "B" }),
    ];
    const result = await applyRecordTransformation(
      runtime(
        {
          attributes: ["items", "keys"],
          attribute_types: { items: "array", keys: "string" },
          payload_format: "object",
        },
        {
          mode: "batch",
          response_format: "same",
          response_attribute: "items",
          attribute_values: {
            items: { source: "batch" },
            keys: { source: "static", value: "pii" },
          },
        },
      ),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(result[0]!.data).toEqual({ id: 1, name: "REDACTED-A" });
    expect(result[1]!.data).toEqual({ id: 2, name: "REDACTED-B" });
  });

  it("honors response format overrides for selected response attributes", async () => {
    const fakeFetch = async () =>
      jsonResponse([{ row: { id: 1, name: "X" }, ignored: "metadata" }]);
    const result = await applyRecordTransformation(
      runtime(
        {
          attributes: ["row"],
          attribute_types: { row: "object" },
          payload_format: "object",
        },
        {
          mode: "row",
          response_format: "array",
          response_attribute: "row",
          attribute_values: { row: { source: "row" } },
        },
      ),
      [record(0, { id: 1, name: "A" })],
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(result[0]!.data).toEqual({ id: 1, name: "X" });
  });

  it("fails when the configured response attribute is missing", async () => {
    const fakeFetch = async () => jsonResponse({ rows: [{ id: 1, name: "X" }] });
    await expect(
      applyRecordTransformation(
        runtime(
          {
            attributes: ["items", "keys"],
            attribute_types: { items: "array", keys: "string" },
            payload_format: "object",
          },
          {
            mode: "batch",
            response_attribute: "items",
            attribute_values: {
              items: { source: "batch" },
              keys: { source: "static", value: "pii" },
            },
          },
        ),
        [record(0, { id: 1, name: "A" })],
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/missing response attribute "items"/);
  });

  it("resolves secret headers, overrides idempotency header, and keeps keys stable", async () => {
    const seenHeaders: Array<Record<string, string>> = [];
    const fakeFetch = (async (_url: string | URL | Request, init?: RequestInit) => {
      seenHeaders.push(init?.headers as Record<string, string>);
      return jsonResponse({ email: "x", phone: "y" });
    });
    const records = [record(0, { email: "a", phone_number: "b" })];
    await applyRecordTransformation(
      runtime(
        { headers: { Authorization: "secret://api-token", "X-Fixed": "1" }, idempotency_header: "X-Request-Key" },
        { mode: "row" },
      ),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(seenHeaders[0]!.Authorization).toBe("top-secret-token");
    expect(seenHeaders[0]!["X-Fixed"]).toBe("1");
    expect(seenHeaders[0]!["content-type"]).toBe("application/json");
    expect(seenHeaders[0]!["X-Request-Key"]).toMatch(/^[0-9a-f]{64}$/);
    expect(seenHeaders[0]!["Idempotency-Key"]).toBeUndefined();

    await applyRecordTransformation(
      runtime({ idempotency_header: "" }, { mode: "row" }),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(seenHeaders[1]!["Idempotency-Key"]).toBeUndefined();
  });

  it("fails on missing secrets before calling the endpoint", async () => {
    let called = false;
    const fakeFetch = (async () => {
      called = true;
      return jsonResponse({ email: "x", phone: "y" });
    });
    await expect(
      applyRecordTransformation(
        runtime({ headers: { Authorization: "secret://missing" } }, { mode: "row" }),
        [record(0, { email: "a", phone_number: "b" })],
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/missing secret/);
    expect(called).toBe(false);
  });

  it("blocks private network targets by default and allows the admin opt-in", async () => {
    let called = false;
    const fakeFetch = (async () => {
      called = true;
      return jsonResponse({ email: "x", phone: "y" });
    });
    await expect(
      applyRecordTransformation(
        runtime({ url: "http://127.0.0.1:9999/transform", allow_private_network: false }, { mode: "row" }),
        [record(0, { email: "a", phone_number: "b" })],
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/blocked private/);
    expect(called).toBe(false);
    await applyRecordTransformation(
      runtime({ url: "http://127.0.0.1:9999/transform", allow_private_network: true }, { mode: "row" }),
      [record(0, { email: "a", phone_number: "b" })],
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(called).toBe(true);
  });

  it("chunks batch calls by row count and byte limit", async () => {
    const sizes: number[] = [];
    const fakeFetch = (async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as { email: unknown[] };
      sizes.push(body.email.length);
      return jsonResponse({
        email: body.email.map(() => "r"),
        phone: body.email.map(() => "p"),
      });
    });
    const records = Array.from({ length: 5 }, (_, index) =>
      record(index, { email: `user${index}@example.test`, phone_number: "123" }),
    );
    await applyRecordTransformation(runtime({}, { batch_size: 2 }), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(sizes).toEqual([2, 2, 1]);

    sizes.length = 0;
    await applyRecordTransformation(runtime({}, { batch_size: 100, max_bytes: 70 }), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(sizes.length).toBeGreaterThan(1);
    expect(sizes.reduce((sum, size) => sum + size, 0)).toBe(5);
  });

  it("rejects a single payload row larger than max_bytes", async () => {
    let called = false;
    const fakeFetch = (async () => {
      called = true;
      return jsonResponse({ email: [], phone: [] });
    });
    await expect(
      applyRecordTransformation(
        runtime({}, { batch_size: 100, max_bytes: 20 }),
        [record(0, { email: "a-very-long-address@example.test", phone_number: "123" })],
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/exceeds max_bytes/);
    expect(called).toBe(false);
  });

  it("bounds parallel row calls to the transform concurrency and keeps record order", async () => {
    let active = 0;
    let peak = 0;
    const started: number[] = [];
    const release = Promise.withResolvers<void>();
    const twoInFlight = Promise.withResolvers<void>();
    const fakeFetch = (async (_url: string | URL | Request, init?: RequestInit) => {
      active += 1;
      peak = Math.max(peak, active);
      const body = JSON.parse(String(init?.body)) as Record<string, unknown>;
      started.push(Number(body.email));
      if (active === 2) twoInFlight.resolve();
      await release.promise;
      active -= 1;
      return jsonResponse({ email: `r${body.email}`, phone: "p" });
    });
    const records = Array.from({ length: 6 }, (_, index) =>
      record(index, { email: index, phone_number: "p" }),
    );
    const pending = applyRecordTransformation(
      runtime({ max_concurrency: 2 }, { mode: "row_parallel", concurrency: 5 }),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    await twoInFlight.promise;
    expect(peak).toBe(2);
    release.resolve();
    const result = await pending;
    expect(peak).toBe(2);
    expect(result.map((item) => item.data.email)).toEqual(["r0", "r1", "r2", "r3", "r4", "r5"]);
    expect(started).toHaveLength(6);
  });

  it("retries retryable statuses with Retry-After and fails on non-retryable 4xx", async () => {
    let attempts = 0;
    const flaky = (async () => {
      attempts += 1;
      if (attempts === 1) return jsonResponse({ error: "slow" }, 429, { "retry-after": "0" });
      if (attempts === 2) return jsonResponse({ error: "down" }, 503, { "retry-after": "0" });
      return jsonResponse({ email: "ok", phone: "ok" });
    });
    const records = [record(0, { email: "a", phone_number: "b" })];
    const result = await applyRecordTransformation(runtime({}, { mode: "row" }), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: flaky,
    });
    expect(attempts).toBe(3);
    expect(result[0]!.data.email).toBe("ok");

    attempts = 0;
    const rejected = (async () => {
      attempts += 1;
      return jsonResponse({ error: "bad request" }, 400);
    });
    const error = await applyRecordTransformation(runtime({}, { mode: "row" }), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: rejected,
    }).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(ConnectorError);
    expect((error as ConnectorError).errorClass).toBe("config");
    expect((error as ConnectorError).retryable).toBe(false);
    expect(attempts).toBe(1);
  });

  it("treats a per-request abort/timeout that is not the job signal as retryable", async () => {
    let attempts = 0;
    const fakeFetch = (async () => {
      attempts += 1;
      if (attempts === 1) throw new DOMException("The operation timed out.", "TimeoutError");
      return jsonResponse({ email: "ok", phone: "ok" });
    });
    const result = await applyRecordTransformation(
      runtime({}, { mode: "row" }),
      [record(0, { email: "a", phone_number: "b" })],
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(attempts).toBe(2);
    expect(result[0]!.data.email).toBe("ok");
  });

  it("exhausts retries and reports a transient failure with diagnostics", async () => {
    let attempts = 0;
    const failing = (async () => {
      attempts += 1;
      return jsonResponse({ error: "down" }, 500, {
        "retry-after": "0",
        "x-request-id": "req-down",
      });
    });
    const error = await applyRecordTransformation(
      runtime({ max_attempts: 2 }, { mode: "row" }),
      [record(0, { email: "a", phone_number: "b" })],
      { signal: new AbortController().signal, lookup, fetchImpl: failing },
    ).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(ConnectorError);
    expect((error as ConnectorError).errorClass).toBe("transient");
    expect(attempts).toBe(2);
    expect(error).toBeInstanceOf(TransformRequestError);
    const diagnostics = (error as TransformRequestError).diagnostics;
    expect(diagnostics.failureKind).toBe("http");
    expect(diagnostics.endpoint).toBe("https://api.example.test/transform");
    expect(diagnostics.statusCode).toBe(500);
    expect(diagnostics.responseBody).toBe(JSON.stringify({ error: "down" }));
    expect(diagnostics.requestBody).toBe(JSON.stringify({ email: "a", phone: "b" }));
    expect(diagnostics.requestBodyTruncated).toBe(false);
    expect(diagnostics.requestId).toBe("req-down");
    expect(diagnostics.retryable).toBe(true);
    expect(diagnostics.attempts).toBe(2);
  });

  it("fails strictly on malformed JSON and shape violations", async () => {
    const records = [record(0, { email: "a", phone_number: "b" })];
    const run = (
      body: string,
      defOverrides: Partial<PayloadTransformRow> = {},
      bindingOverrides: Partial<StreamTransformationRow> = {},
    ) => {
      const fakeFetch = async () => new Response(body, { status: 200 });
      return applyRecordTransformation(
        runtime({ max_attempts: 1, ...defOverrides }, { mode: "row", ...bindingOverrides }),
        records,
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      );
    };
    const nonJson = await run("not json").catch((caught: unknown) => caught);
    expect(nonJson).toBeInstanceOf(TransformRequestError);
    expect((nonJson as Error).message).toContain("non-JSON");
    expect((nonJson as TransformRequestError).diagnostics.failureKind).toBe("invalid_response");
    expect((nonJson as TransformRequestError).diagnostics.responseBody).toBe("not json");
    const shapeError = await run(JSON.stringify({ email: "x" })).catch((caught: unknown) => caught);
    expect(shapeError).toBeInstanceOf(TransformRequestError);
    expect((shapeError as Error).message).toContain('missing attribute "phone"');
    expect((shapeError as TransformRequestError).diagnostics.failureKind).toBe("invalid_shape");
    expect((shapeError as TransformRequestError).diagnostics.requestBody).toBe(
      JSON.stringify({ email: "a", phone: "b" }),
    );
    expect((shapeError as TransformRequestError).diagnostics.responseBody).toBe(
      JSON.stringify({ email: "x" }),
    );
    await expect(run(JSON.stringify({ email: "x", phone: "y", extra: 1 }))).rejects.toThrow(/undeclared/);
    await expect(
      run(JSON.stringify({ email: ["x"], phone: ["y"] }), { payload_format: "array" }, { mode: "batch" }),
    ).rejects.toThrow(/JSON array/);
    await expect(
      run(
        JSON.stringify({ email: ["x", "y"], phone: ["a", "b"] }),
        { payload_format: "object" },
        { mode: "batch" },
      ),
    ).rejects.toThrow(/2 rows for 1 request row/);
  });

  it("wraps entire row and entire batch under the input attribute", async () => {
    const requests: unknown[] = [];
    const transformRows = (rows: Array<Record<string, unknown>>) =>
      rows.map((row) => ({ ...row, name: `REDACTED-${String(row.name)}` }));
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as unknown;
      requests.push(body);
      const items = (Array.isArray(body) ? body : [body]) as Array<Record<string, unknown>>;
      const transformed = items.map((item) =>
        Array.isArray(item.row)
          ? { row: transformRows(item.row as Array<Record<string, unknown>>) }
          : { row: transformRows([item.row as Record<string, unknown>])[0] },
      );
      return jsonResponse(Array.isArray(body) ? transformed : transformed[0]);
    };
    const records = [
      record(0, { id: 1, name: "A", amount: 2 }),
      record(1, { id: 2, name: "B", amount: 3 }),
    ];
    const batchResult = await applyRecordTransformation(
      runtime(
        { attributes: ["row"] },
        { attribute_values: { row: { source: "batch" } }, mode: "batch" },
      ),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(requests[0]).toEqual({
      row: [
        { id: 1, name: "A", amount: 2 },
        { id: 2, name: "B", amount: 3 },
      ],
    });
    expect(batchResult[0]!.data).toEqual({ id: 1, name: "REDACTED-A", amount: 2 });
    expect(batchResult[1]!.data).toEqual({ id: 2, name: "REDACTED-B", amount: 3 });

    const rowResult = await applyRecordTransformation(
      runtime(
        { attributes: ["row"] },
        { attribute_values: { row: { source: "row" } }, mode: "row" },
      ),
      [records[0]!],
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(requests[1]).toEqual({ row: { id: 1, name: "A", amount: 2 } });
    expect(rowResult[0]!.data).toEqual({ id: 1, name: "REDACTED-A", amount: 2 });
  });

  it("sends additional row attributes from selected columns and fixed JSON values", async () => {
    const requests: unknown[] = [];
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as unknown;
      requests.push(body);
      const items = (Array.isArray(body) ? body : [body]) as Array<Record<string, unknown>>;
      const transformed = items.map((item) => ({
        ...item,
        payload: {
          ...(item.payload as Record<string, unknown>),
          name: `REDACTED-${String((item.payload as Record<string, unknown>).name)}`,
        },
      }));
      return jsonResponse(Array.isArray(body) ? transformed : transformed[0]);
    };
    const records = [
      record(0, { id: 1, name: "A", amount: 2 }),
      record(1, { id: 2, name: "B", amount: 3 }),
    ];
    const result = await applyRecordTransformation(
      runtime(
        { attributes: ["payload", "tenant", "environment", "source_column"] },
        {
          attribute_values: {
            payload: { source: "row" },
            tenant: { source: "static", value: "acme" },
            environment: { source: "static", value: { name: "prod" } },
            source_column: { source: "column", column: "amount" },
          },
          mode: "row",
        },
      ),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(requests[0]).toEqual({
      payload: { id: 1, name: "A", amount: 2 },
      tenant: "acme",
      environment: { name: "prod" },
      source_column: 2,
    });
    expect(requests[1]).toEqual({
      payload: { id: 2, name: "B", amount: 3 },
      tenant: "acme",
      environment: { name: "prod" },
      source_column: 3,
    });
    expect(result[0]!.data).toEqual({ id: 1, name: "REDACTED-A", amount: 2 });
    expect(result[1]!.data).toEqual({ id: 2, name: "REDACTED-B", amount: 3 });
  });

  it("sends an entire batch under one attribute with manual values in object batch mode", async () => {
    const requests: unknown[] = [];
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as {
        items: Array<Record<string, unknown>>;
        keys: string;
      };
      requests.push(body);
      return jsonResponse({
        items: body.items.map((row) => ({
          ...row,
          name: `REDACTED-${String(row.name)}`,
        })),
        keys: body.keys,
      });
    };
    const records = [
      record(0, { id: 1, name: "A", amount: 2 }),
      record(1, { id: 2, name: "B", amount: 3 }),
    ];
    const runtimeConfig = runtime(
      {
        attributes: ["items", "keys"],
        attribute_types: { items: "array", keys: "string" },
        payload_format: "object",
      },
      {
        mode: "batch",
        attribute_values: {
          items: { source: "batch" },
          keys: { source: "static", value: "pii" },
        },
      },
    );
    const result = await applyRecordTransformation(runtimeConfig, records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(requests[0]).toEqual({
      items: [
        { id: 1, name: "A", amount: 2 },
        { id: 2, name: "B", amount: 3 },
      ],
      keys: "pii",
    });
    expect(result[0]!.data).toEqual({ id: 1, name: "REDACTED-A", amount: 2 });
    expect(result[1]!.data).toEqual({ id: 2, name: "REDACTED-B", amount: 3 });

    const preview = await previewTransformRecord(runtimeConfig, records[0]!.data, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(preview.payload).toEqual({
      items: [{ id: 1, name: "A", amount: 2 }],
      keys: "pii",
    });
    expect(preview.data).toEqual({ id: 1, name: "REDACTED-A", amount: 2 });
  });

  it("wraps row payloads in a one-item array for array payload format", async () => {
    const requests: unknown[] = [];
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as Array<{ row: Record<string, unknown> }>;
      requests.push(body);
      return jsonResponse(body.map((item) => ({ row: { ...item.row, name: "X" } })));
    };
    const result = await applyRecordTransformation(
      runtime(
        { attributes: ["row"], payload_format: "object" },
        {
          mode: "row",
          payload_format: "array",
          attribute_values: { row: { source: "row" } },
        },
      ),
      [record(0, { id: 1, name: "A" })],
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(requests[0]).toEqual([{ row: { id: 1, name: "A" } }]);
    expect(result[0]!.data).toEqual({ id: 1, name: "X" });
  });

  it("wraps a whole-batch payload in an array when the binding overrides format", async () => {
    const requests: unknown[] = [];
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as Array<{
        items: Array<Record<string, unknown>>;
        keys: string;
      }>;
      requests.push(body);
      return jsonResponse(
        body.map((entry) => ({
          items: entry.items.map((row) => ({ ...row, name: `REDACTED-${String(row.name)}` })),
          keys: entry.keys,
        })),
      );
    };
    const records = [
      record(0, { id: 1, name: "A" }),
      record(1, { id: 2, name: "B" }),
    ];
    const result = await applyRecordTransformation(
      runtime(
        {
          attributes: ["items", "keys"],
          attribute_types: { items: "array", keys: "string" },
          payload_format: "object",
        },
        {
          mode: "batch",
          payload_format: "array",
          attribute_values: {
            items: { source: "batch" },
            keys: { source: "static", value: "pii" },
          },
        },
      ),
      records,
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(requests[0]).toEqual([
      {
        items: [
          { id: 1, name: "A" },
          { id: 2, name: "B" },
        ],
        keys: "pii",
      },
    ]);
    expect(result[0]!.data).toEqual({ id: 1, name: "REDACTED-A" });
    expect(result[1]!.data).toEqual({ id: 2, name: "REDACTED-B" });
  });

  it("fails entire-row transformations when response wrappers, row keys, or row count do not match", async () => {
    const records = [record(0, { id: 1, name: "A" }), record(1, { id: 2, name: "B" })];
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as unknown;
      if (Array.isArray(body)) return jsonResponse([{ row: [{ id: 1, name: "X" }] }]);
      return jsonResponse({ row: { id: 1 } });
    };
    await expect(
      applyRecordTransformation(
        runtime(
          { attributes: ["row"], max_attempts: 1 },
          {
            attribute_values: { row: { source: "batch" } },
            mode: "batch",
            payload_format: "array",
          },
        ),
        records,
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/rows/);
    await expect(
      applyRecordTransformation(
        runtime(
          { attributes: ["row"], max_attempts: 1 },
          { attribute_values: { row: { source: "row" } }, mode: "row" },
        ),
        [records[0]!],
        { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
      ),
    ).rejects.toThrow(/missing attribute "name"/);

    const wrongWrapper = async () => jsonResponse({});
    await expect(
      applyRecordTransformation(
        runtime(
          { attributes: ["row"], max_attempts: 1 },
          { attribute_values: { row: { source: "row" } }, mode: "row" },
        ),
        [records[0]!],
        { signal: new AbortController().signal, lookup, fetchImpl: wrongWrapper },
      ),
    ).rejects.toThrow(/missing attribute "row"/);
  });

  it("previews one record once and reports skipped empty mapped rows", async () => {
    let calls = 0;
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      calls += 1;
      const body = JSON.parse(String(init?.body)) as {
        row: Array<Record<string, unknown>>;
      };
      return jsonResponse({
        row: body.row.map((item) => ({ ...item, name: "REDACTED" })),
      });
    };
    const preview = await previewTransformRecord(
      runtime(
        { attributes: ["row"] },
        { attribute_values: { row: { source: "batch" } }, mode: "batch", payload_format: "object" },
      ),
      { id: 1, name: "A" },
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(calls).toBe(1);
    expect(preview.skipped).toBe(false);
    expect(preview.payload).toEqual({ row: [{ id: 1, name: "A" }] });
    expect(preview.data).toEqual({ id: 1, name: "REDACTED" });

    const skipped = await previewTransformRecord(
      runtime({}, { mode: "row" }),
      { email: null, phone_number: null },
      { signal: new AbortController().signal, lookup, fetchImpl: fakeFetch },
    );
    expect(skipped.skipped).toBe(true);
    expect(calls).toBe(1);
  });

  it("samples a source record and produces a renamed, transformed, and hashed destination row", async () => {
    const read: SourceConnector["read"] = async function* () {
      yield {
        records: [
          {
            stream: "users",
            namespace: "src",
            data: { id: 1, name: "Alice" },
            emittedAt: new Date(0).toISOString(),
          },
          {
            stream: "users",
            namespace: "src",
            data: { id: 2, name: "Bob" },
            emittedAt: new Date(0).toISOString(),
          },
        ],
        state: null,
      };
    };
    const fakeFetch = async (_url: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as {
        row: Array<Record<string, unknown>>;
      };
      return jsonResponse({
        row: body.row.map((item) => ({
          ...item,
          full_name: `REDACTED-${String(item.full_name)}`,
        })),
      });
    };
    const result = await previewStreamTransformation({
      sourceConnector: sourceConnector(read),
      sourceConfig: {},
      stream: configuredStream({ columnRenames: { name: "full_name" }, hashedFields: ["name"] }),
      runtime: runtime(
        { attributes: ["row"] },
        { attribute_values: { row: { source: "batch" } }, mode: "batch", payload_format: "object" },
      ),
      lookup,
      hashedFields: ["name"],
      piiSalt: "salt",
      signal: new AbortController().signal,
      fetchImpl: fakeFetch,
    });
    expect(result.skipped).toBe(false);
    const wrapped = result.requestPayload as { row: Array<Record<string, unknown>> };
    expect(wrapped.row).toHaveLength(1);
    const sent = wrapped.row[0]!;
    expect(Object.keys(sent)).toEqual(["id", "full_name"]);
    expect(["Alice", "Bob"]).toContain(String(sent.full_name));
    const sourceName = String(sent.full_name);
    expect(result.sourceRecord.name).toBe(sourceName);
    const expectedHash = createHmac("sha256", "salt")
      .update(`REDACTED-${sourceName}`)
      .digest("hex");
    expect(result.destinationRecord).toEqual({ id: sent.id as string, full_name: expectedHash });

    await expect(
      sampleSourceRecord(
        sourceConnector(read, ["cdc"]),
        {},
        configuredStream(),
        new AbortController().signal,
      ),
    ).rejects.toThrow(/full_refresh/);
  });

  it("skips empty payload rows and delete markers", async () => {
    let calls = 0;
    const fakeFetch = (async () => {
      calls += 1;
      return jsonResponse({ email: "x", phone: "y" });
    });
    const records = [
      record(0, { email: null, phone_number: null }),
      record(1, { email: "a", phone_number: "b" }, { deleted: true }),
      record(2, { email: "a", phone_number: "b" }),
    ];
    const result = await applyRecordTransformation(runtime({ max_attempts: 1 }, { mode: "row" }), records, {
      signal: new AbortController().signal,
      lookup,
      fetchImpl: fakeFetch,
    });
    expect(calls).toBe(1);
    expect(result[0]).toBe(records[0]!);
    expect(result[1]!).toEqual(records[1]!);
    expect(result[2]!.data.email).toBe("x");
  });

  it("aborts in-flight work when the signal is cancelled", async () => {
    const controller = new AbortController();
    const started = Promise.withResolvers<void>();
    const fakeFetch = ((_url: string | URL | Request, init?: RequestInit) => {
      started.resolve();
      return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("aborted", "AbortError"));
        });
      });
    });
    const pending = applyRecordTransformation(
      runtime({}, { mode: "batch" }),
      [record(0, { email: "a", phone_number: "b" })],
      { signal: controller.signal, lookup, fetchImpl: fakeFetch },
    );
    await started.promise;
    controller.abort();
    await expect(pending).rejects.toBeInstanceOf(CancelledError);
  });

  it("runs a single synchronous test request and validates the sample shape", async () => {
    let calls = 0;
    const fakeFetch = (async (_url: string | URL | Request, init?: RequestInit) => {
      calls += 1;
      const body = JSON.parse(String(init?.body)) as { email: string; phone: string };
      return jsonResponse({ email: "redacted", phone: body.phone });
    });
    const result = await testTransformPayload(
      definition(),
      "row",
      { email: "a@example.test", phone: "123" },
      { lookup, fetchImpl: fakeFetch },
    );
    expect(result.statusCode).toBe(200);
    expect(result.response).toEqual({ email: "redacted", phone: "123" });
    expect(calls).toBe(1);

    await expect(
      testTransformPayload(definition(), "row", { email: "a" }, { lookup, fetchImpl: fakeFetch }),
    ).rejects.toThrow(/missing/);
    expect(calls).toBe(1);

    const failing = async () =>
      jsonResponse(
        { error: "upstream failure", echoed: "a@example.test" },
        500,
        { "x-request-id": "req-test-500", "retry-after": "12" },
      );
    const failure = await testTransformPayload(
      definition(),
      "row",
      { email: "a", phone: "b" },
      { lookup, fetchImpl: failing },
    ).catch((caught: unknown) => caught);
    expect(failure).toBeInstanceOf(TransformRequestError);
    expect((failure as Error).message).toContain("HTTP 500");
    const diagnostics = (failure as TransformRequestError).diagnostics;
    expect(diagnostics.failureKind).toBe("http");
    expect(diagnostics.statusCode).toBe(500);
    expect(diagnostics.contentType).toBe("application/json");
    expect(diagnostics.requestBody).toBe(JSON.stringify({ email: "a", phone: "b" }));
    expect(diagnostics.requestBodyTruncated).toBe(false);
    expect(diagnostics.responseBody).toContain("upstream failure");
    expect(diagnostics.responseBodyTruncated).toBe(false);
    expect(diagnostics.requestId).toBe("req-test-500");
    expect(diagnostics.retryAfter).toBe("12");
    expect(diagnostics.retryable).toBe(true);
    expect(diagnostics.attempts).toBe(1);

    const hugeBody = await testTransformPayload(
      definition(),
      "row",
      { email: "a", phone: "b" },
      { lookup, fetchImpl: async () => new Response("x".repeat(5000), { status: 500 }) },
    ).catch((caught: unknown) => caught);
    const hugeDiagnostics = (hugeBody as TransformRequestError).diagnostics;
    expect(hugeDiagnostics.responseBodyTruncated).toBe(true);
    expect(new TextEncoder().encode(hugeDiagnostics.responseBody ?? "").byteLength).toBeLessThanOrEqual(4096);
  });
});
