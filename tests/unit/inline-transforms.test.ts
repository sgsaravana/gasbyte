import { describe, expect, it } from "bun:test";
import type { PayloadTransformRow, StreamTransformationRow } from "../../src/db/payload-transform-repo.ts";
import {
  applyRecordTransformation,
  createTransformExecutionTrace,
  testTransformPayload,
  TransformRequestError,
  type TransformRuntime,
} from "../../src/runtime/payload-transforms.ts";
import {
  executeInlineTransformScript,
  InlineScriptExecutionError,
  validateInlineTransformScript,
} from "../../src/runtime/inline-transform-sandbox.ts";
import type { RecordMessage } from "../../src/core/types.ts";

function inlineDefinition(overrides: Partial<PayloadTransformRow> = {}): PayloadTransformRow {
  return {
    id: "11111111-1111-4111-8111-111111111111",
    workspace_id: "22222222-2222-4222-8222-222222222222",
    name: "inline-redact",
    description: null,
    kind: "inline_ts",
    url: "",
    headers: {},
    script_source: "export default function transform(input) { return input; }",
    attributes: ["items"],
    attribute_types: { items: "array" },
    payload_format: "object",
    timeout_ms: 1000,
    max_attempts: 1,
    max_concurrency: 4,
    rate_limit_per_minute: null,
    idempotency_header: "",
    allow_private_network: false,
    enabled: true,
    created_by: null,
    created_at: new Date(),
    updated_at: new Date(),
    ...overrides,
  };
}

function inlineBinding(
  overrides: Partial<StreamTransformationRow> = {},
): StreamTransformationRow {
  return {
    connection_id: "33333333-3333-4333-8333-333333333333",
    namespace: "src",
    stream: "items",
    transform_id: "11111111-1111-4111-8111-111111111111",
    mode: "batch",
    payload_format: null,
    response_format: "same",
    response_attribute: null,
    attribute_values: { items: { source: "batch" } },
    batch_size: 100,
    max_bytes: 1_048_576,
    concurrency: 4,
    created_at: new Date(),
    updated_at: new Date(),
    ...overrides,
  };
}

function record(index: number, data: Record<string, unknown>): RecordMessage {
  return {
    stream: "items",
    namespace: "src",
    data: data as RecordMessage["data"],
    emittedAt: new Date(0).toISOString(),
  };
}

describe("inline TypeScript transform sandbox", () => {
  it("transpiles and executes a typed default-exported transform", async () => {
    const result = await executeInlineTransformScript(
      `
      interface Row { name: string; amount: number }
      export default function transform(items: Row[]): Row[] {
        return redact(items);
      }
      const redact = (items: Row[]) =>
        items.map((row) => ({ name: \`REDACTED-\${row.name}\`, amount: row.amount * 2 }));
      `,
      [{ name: "Alice", amount: 2 }, { name: "Bob", amount: 3 }],
      1000,
    );
    expect(result).toEqual([
      { name: "REDACTED-Alice", amount: 4 },
      { name: "REDACTED-Bob", amount: 6 },
    ]);
  });

  it("bundles installed npm package imports such as date-fns", async () => {
    const result = await executeInlineTransformScript(
      `
      import { format } from "date-fns";
      export default function transform(input: { year: number; month: number; day: number }) {
        const date = new Date(input.year, input.month - 1, input.day, 12);
        return {
          ...input,
          formatted: format(date, "yyyy-MM-dd"),
          globals: {
            require: typeof require,
            module: typeof module,
            exports: typeof exports,
            process: typeof process,
          },
        };
      }
      `,
      { year: 2020, month: 1, day: 2 },
      2000,
    );
    expect(result).toEqual({
      year: 2020,
      month: 1,
      day: 2,
      formatted: "2020-01-02",
      globals: { require: "undefined", module: "undefined", exports: "undefined", process: "undefined" },
    });
  });

  it("validates syntax, default export, and disallowed imports", async () => {
    await expect(
      validateInlineTransformScript("export default function transform(input) { return input; }"),
    ).resolves.toBeUndefined();
    await expect(validateInlineTransformScript("export function transform(input) { return input; }"))
      .rejects.toThrow(/export default/);
    await expect(validateInlineTransformScript("export default function ("))
      .rejects.toThrow(/compile failed/);
    await expect(
      validateInlineTransformScript("import fs from 'node:fs'; export default (input) => input;"),
    ).rejects.toThrow(/not allowed/);
    await expect(
      validateInlineTransformScript("import pkg from '../../package.json'; export default (input) => input;"),
    ).rejects.toThrow(/not allowed/);
    await expect(
      validateInlineTransformScript("export default (input) => import('date-fns');"),
    ).rejects.toThrow(/dynamic import/);
    await expect(
      validateInlineTransformScript("export default (input) => require('date-fns');"),
    ).rejects.toThrow(/require/);
    await expect(
      validateInlineTransformScript(
        "import { x } from 'not-installed-package-xyz'; export default (input) => ({ x });",
      ),
    ).rejects.toThrow(/not installed/);
  });

  it("exposes no host process, network, module loader, or environment APIs", async () => {
    const result = await executeInlineTransformScript(
      `
      export default function transform() {
        return {
          fetch: typeof fetch,
          process: typeof process,
          require: typeof require,
          Bun: typeof Bun,
          globalProcess: typeof globalThis.process,
        };
      }
      `,
      {},
      1000,
    );
    expect(result).toEqual({
      fetch: "undefined",
      process: "undefined",
      require: "undefined",
      Bun: "undefined",
      globalProcess: "undefined",
    });
  });

  it("rejects async transforms and enforces timeouts", async () => {
    await expect(
      executeInlineTransformScript(
        "export default async function transform(input) { return input; }",
        {},
        1000,
      ),
    ).rejects.toThrow(/synchronously/);
    const timeout = await executeInlineTransformScript(
      "export default function transform() { while (true) {} }",
      {},
      50,
    ).catch((caught: unknown) => caught);
    expect(timeout).toBeInstanceOf(InlineScriptExecutionError);
    expect((timeout as InlineScriptExecutionError).failureKind).toBe("timeout");
  });
});

describe("inline TypeScript transform runtime", () => {
  it("runs in exact batch/row payload modes and records trace counts", async () => {
    const trace = createTransformExecutionTrace();
    const definition = inlineDefinition({
      script_source: `
        export default function transform(input) {
          return {
            items: input.items.map((row) => ({ ...row, name: \`SCRIPT-\${row.name}\` })),
          };
        }
      `,
      attribute_types: { items: "array" },
      payload_format: "object",
    });
    const runtime: TransformRuntime = {
      definition,
      binding: inlineBinding({
        mode: "batch",
        attribute_values: { items: { source: "batch" } },
      }),
    };
    const result = await applyRecordTransformation(
      runtime,
      [
        record(0, { id: 1, name: "A", amount: 2 }),
        record(1, { id: 2, name: "B", amount: 3 }),
      ],
      { signal: new AbortController().signal, lookup: () => null, trace },
    );
    expect(result[0]!.data).toEqual({ id: 1, name: "SCRIPT-A", amount: 2 });
    expect(result[1]!.data).toEqual({ id: 2, name: "SCRIPT-B", amount: 3 });
    expect(trace).toMatchObject({
      requests: 1,
      attempts: 1,
      transformedRows: 2,
      matchedRows: 2,
      statusCode: null,
      rateLimitHits: 0,
    });
  });

  it("supports row mode wrapper and response attribute extraction", async () => {
    const runtime: TransformRuntime = {
      definition: inlineDefinition({
        attributes: ["row"],
        attribute_types: { row: "object" },
        payload_format: "object",
        script_source: `
          export default function transform(input) {
            return { row: { ...input.row, email: "REDACTED" } };
          }
        `,
      }),
      binding: inlineBinding({
        mode: "row",
        attribute_values: { row: { source: "row" } },
      }),
    };
    const result = await applyRecordTransformation(
      runtime,
      [record(0, { id: 1, email: "a@example.test", name: "A" })],
      { signal: new AbortController().signal, lookup: () => null },
    );
    expect(result[0]!.data).toEqual({ id: 1, email: "REDACTED", name: "A" });
  });

  it("reports script failures with redacted diagnostics and fails closed", async () => {
    const runtime: TransformRuntime = {
      definition: inlineDefinition({
        script_source: `
          export default function transform(input) {
            throw new Error("boom");
          }
        `,
      }),
      binding: inlineBinding(),
    };
    const error = await applyRecordTransformation(
      runtime,
      [record(0, { id: 1, name: "A" })],
      { signal: new AbortController().signal, lookup: () => null },
    ).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(TransformRequestError);
    const transformError = error as TransformRequestError;
    expect(transformError.diagnostics.failureKind).toBe("script");
    expect(transformError.diagnostics.endpoint).toBe("inline:inline-redact");
    expect(transformError.diagnostics.requestBody).toBe(
      JSON.stringify({ items: [{ id: 1, name: "A" }] }),
    );
    expect(transformError.diagnostics.cause).toContain("boom");
    expect(transformError.retryable).toBe(false);
  });

  it("runs test payloads without an HTTP status code", async () => {
    const result = await testTransformPayload(
      inlineDefinition({
        attributes: ["name"],
        attribute_types: { name: "string" },
        script_source: `
          export default function transform(input) {
            return { name: \`X-\${input.name}\` };
          }
        `,
      }),
      "row",
      { name: "Alice" },
      { lookup: () => null },
    );
    expect(result.statusCode).toBeNull();
    expect(result.response).toEqual({ name: "X-Alice" });
    expect(result.durationMs).toBeGreaterThanOrEqual(0);
  });
});
