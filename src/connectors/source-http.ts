import { z } from "zod";
import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  JsonObject,
  JsonSchema,
  JsonValue,
  ReadBatch,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { pickFields, toJsonObject } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import { assertSafeOutboundUrl, connectorAllowsPrivateNetwork } from "../core/egress.ts";

const streamSchema = z.object({
  name: z.string().min(1),
  path: z.string().min(1),
  records: z.string().min(1).default("$[*]"),
  namespace: z.string().min(1).default("main"),
  primary_key: z.array(z.string()).default([]),
  cursor: z
    .object({
      field: z.string().min(1),
      param: z.string().min(1),
    })
    .optional(),
  schema: z.record(z.string(), z.unknown()).optional(),
});

const authSchema = z.object({
  type: z.enum(["none", "bearer", "basic", "api_key"]).default("none"),
  token: z.string().optional(),
  username: z.string().optional(),
  password: z.string().optional(),
  header: z.string().optional(),
});

const paginationSchema = z.object({
  type: z.enum(["none", "page", "offset"]).default("none"),
  param: z.string().default("page"),
  size_param: z.string().optional(),
  size: z.number().int().min(1).max(1000).default(100),
  offset_param: z.string().default("offset"),
  start: z.number().int().min(0).default(1),
});

const httpConfigSchema = z.object({
  base_url: z.string().url(),
  headers: z.record(z.string(), z.string()).default({}),
  auth: authSchema.default({ type: "none" }),
  pagination: paginationSchema.default({
    type: "none",
    param: "page",
    size: 100,
    offset_param: "offset",
    start: 1,
  }),
  streams: z.array(streamSchema).min(1),
  max_pages: z.number().int().min(1).max(100_000).default(1000),
  timeout_ms: z.number().int().min(100).max(120_000).default(30_000),
});

type HttpConfig = z.infer<typeof httpConfigSchema>;
type HttpStream = z.infer<typeof streamSchema>;

const spec: ConnectorSpec = {
  name: "source-http",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  connectionSpecification: {
    type: "object",
    properties: {
      base_url: { type: "string", format: "uri" },
      auth: {
        type: "object",
        properties: {
          type: { type: "string", enum: ["none", "bearer", "basic", "api_key"] },
          token: { type: "string", format: "password" },
          username: { type: "string" },
          password: { type: "string", format: "password" },
          header: { type: "string" },
        },
      },
      pagination: {
        type: "object",
        properties: {
          type: { type: "string", enum: ["none", "page", "offset"] },
          param: { type: "string" },
          size_param: { type: "string" },
          size: { type: "integer" },
          offset_param: { type: "string" },
          start: { type: "integer" },
        },
      },
      streams: {
        type: "array",
        items: {
          type: "object",
          properties: {
            name: { type: "string" },
            path: { type: "string" },
            records: { type: "string" },
            namespace: { type: "string" },
            primary_key: { type: "array", items: { type: "string" } },
            cursor: {
              type: "object",
              properties: { field: { type: "string" }, param: { type: "string" } },
            },
          },
          required: ["name", "path"],
        },
      },
    },
    required: ["base_url", "streams"],
  },
  capabilities: { readModes: ["full_refresh", "incremental"], transport: ["stdio"] },
};

function parseConfig(config: JsonObject): HttpConfig {
  return httpConfigSchema.parse(config);
}

function authHeaders(config: HttpConfig): Record<string, string> {
  const auth = config.auth;
  if (auth.type === "bearer") return { authorization: `Bearer ${auth.token ?? ""}` };
  if (auth.type === "basic") {
    const encoded = Buffer.from(`${auth.username ?? ""}:${auth.password ?? ""}`).toString("base64");
    return { authorization: `Basic ${encoded}` };
  }
  if (auth.type === "api_key") return { [auth.header ?? "X-API-Key"]: auth.token ?? "" };
  return {};
}

/** Minimal JSONPath: `$.data[*]`, `data.items`, `items`. */
function extractRecords(payload: JsonValue, expression: string): JsonObject[] {
  const parts = expression.replace(/^\$\.?/, "").split(".").filter(Boolean);
  if (parts.length === 0) return [];
  let nodes: JsonValue[] = [payload];
  for (const part of parts) {
    const isArray = part.endsWith("[*]");
    const key = isArray ? part.slice(0, -3) : part;
    const next: JsonValue[] = [];
    for (const node of nodes) {
      if (key === "") {
        next.push(node);
        continue;
      }
      if (node === null || typeof node !== "object" || Array.isArray(node)) continue;
      const value = (node as JsonObject)[key];
      if (value === undefined) continue;
      if (isArray && Array.isArray(value)) next.push(...value);
      else if (isArray) next.push(value);
      else next.push(value);
    }
    nodes = next;
  }
  if (nodes.length === 1 && Array.isArray(nodes[0])) nodes = nodes[0] as JsonValue[];
  return nodes
    .filter((node): node is JsonObject => node !== null && typeof node === "object" && !Array.isArray(node))
    .map((node) => node);
}

function inferType(values: JsonValue[]): JsonSchema {
  const present = values.filter((value) => value !== null && value !== undefined);
  if (present.length === 0) return { type: "string" };
  const kinds = new Set(present.map((value) => (Array.isArray(value) ? "array" : typeof value)));
  if (kinds.size > 1) {
    if (kinds.has("object") || kinds.has("array")) return { type: kinds.has("array") ? "array" : "object" };
    return { type: "string" };
  }
  const kind = [...kinds][0];
  if (kind === "number") {
    return present.every((value) => typeof value === "number" && Number.isInteger(value))
      ? { type: "integer" }
      : { type: "number" };
  }
  if (kind === "boolean") return { type: "boolean" };
  if (kind === "object") return { type: "object" };
  if (kind === "array") return { type: "array", items: {} };
  const stringValues = present.filter((value): value is string => typeof value === "string");
  if (stringValues.every((value) => !Number.isNaN(Date.parse(value)) && /[-:T]/.test(value))) {
    return { type: "string", format: "date-time" };
  }
  return { type: "string" };
}

function inferSchema(records: JsonObject[]): JsonSchema {
  const properties: Record<string, JsonSchema> = {};
  for (const record of records) {
    for (const [key, value] of Object.entries(record)) {
      const existing = properties[key];
      if (!existing) {
        properties[key] = inferType([value]);
        continue;
      }
      const merged = inferType([value]);
      if (existing.type !== merged.type) properties[key] = { type: "string" };
    }
  }
  return { type: "object", properties };
}

async function fetchJson(
  url: URL,
  config: HttpConfig,
  stream: HttpStream,
  ctx: ConnectorContext,
): Promise<JsonValue> {
  await assertSafeOutboundUrl(url, {
    allowPrivateNetwork: connectorAllowsPrivateNetwork(),
    label: "HTTP source URL",
  });
  let lastError: unknown;
  for (let attempt = 0; attempt < 4; attempt++) {
    if (ctx.signal.aborted) throw new CancelledError();
    const signal = AbortSignal.any([ctx.signal, AbortSignal.timeout(config.timeout_ms)]);
    let response: Response;
    try {
      response = await fetch(url, {
        method: "GET",
        headers: { accept: "application/json", ...config.headers, ...authHeaders(config) },
        redirect: "manual",
        signal,
      });
    } catch (error) {
      lastError = error;
      if (ctx.signal.aborted) throw new CancelledError();
      await new Promise((resolve) => setTimeout(resolve, 250 * 2 ** attempt));
      continue;
    }
    if (response.status >= 300 && response.status < 400) {
      await response.body?.cancel().catch(() => undefined);
      throw new ConnectorError("config", `HTTP redirects are not followed for ${stream.name}`);
    }
    if (response.status === 429 || response.status >= 500) {
      lastError = new Error(`HTTP ${response.status} for ${url.pathname}`);
      const retryAfter = Number(response.headers.get("retry-after"));
      const delay = Number.isFinite(retryAfter) ? retryAfter * 1000 : 500 * 2 ** attempt;
      await new Promise((resolve) => setTimeout(resolve, Math.min(delay, 10_000)));
      continue;
    }
    if (!response.ok) {
      throw new ConnectorError(
        "config",
        `HTTP ${response.status} for ${stream.name} (${url.pathname}): ${(await response.text()).slice(0, 300)}`,
      );
    }
    try {
      return (await response.json()) as JsonValue;
    } catch (error) {
      throw new ConnectorError("config", `invalid JSON from ${url.pathname}: ${errorMessage(error)}`);
    }
  }
  throw new ConnectorError("transient", `request failed after retries: ${errorMessage(lastError)}`, {
    cause: lastError,
  });
}

function pageUrl(config: HttpConfig, stream: HttpStream, state: { page: number; offset: number }): URL {
  const base = config.base_url.endsWith("/") ? config.base_url : `${config.base_url}/`;
  const url = new URL(stream.path.replace(/^\//, ""), base);
  const pagination = config.pagination;
  if (pagination.type === "page") {
    url.searchParams.set(pagination.param, String(state.page));
    if (pagination.size_param) url.searchParams.set(pagination.size_param, String(pagination.size));
  } else if (pagination.type === "offset") {
    url.searchParams.set(pagination.offset_param, String(state.offset));
    if (pagination.size_param) url.searchParams.set(pagination.size_param, String(pagination.size));
  }
  return url;
}

function cursorValue(record: JsonObject, field: string): JsonValue | undefined {
  const parts = field.split(".");
  let node: JsonValue | undefined = record;
  for (const part of parts) {
    if (node === null || typeof node !== "object" || Array.isArray(node)) return undefined;
    node = (node as JsonObject)[part];
  }
  return node;
}

function compareCursor(a: JsonValue, b: JsonValue): number {
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b));
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const stream = parsed.streams[0]!;
  const url = pageUrl(parsed, stream, { page: parsed.pagination.start, offset: 0 });
  try {
    const payload = await fetchJson(url, parsed, stream, {
      signal: new AbortController().signal,
      logger: () => {},
      batchSize: 100,
    });
    extractRecords(payload, stream.records);
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } catch (error) {
    return { status: "FAILED", message: errorMessage(error) };
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const streams: StreamSchema[] = [];
  const controller = new AbortController();
  for (const stream of parsed.streams) {
    const url = pageUrl(parsed, stream, { page: parsed.pagination.start, offset: 0 });
    const payload = await fetchJson(url, parsed, stream, {
      signal: controller.signal,
      logger: () => {},
      batchSize: parsed.pagination.size,
    });
    const records = extractRecords(payload, stream.records);
    const schema = stream.schema
      ? (stream.schema as JsonSchema)
      : records.length > 0
        ? inferSchema(records.slice(0, 100))
        : { type: "object", properties: {} };
    streams.push({
      name: stream.name,
      namespace: stream.namespace,
      jsonSchema: schema,
      primaryKey: stream.primary_key.length > 0 ? [stream.primary_key] : [],
      cursorFields: stream.cursor ? [stream.cursor.field] : [],
      supportedReadModes: stream.cursor ? ["full_refresh", "incremental"] : ["full_refresh"],
      isResumable: false,
    });
  }
  return { streams };
}

async function* read(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  const parsed = parseConfig(config);
  for (const stream of streams) {
    if (ctx.signal.aborted) throw new CancelledError();
    const definition = parsed.streams.find((candidate) => candidate.name === stream.name);
    if (!definition) throw new ConnectorError("config", `stream ${stream.name} is not defined in the source config`);
    yield* readStream(parsed, definition, stream, states.get(streamKey(stream.namespace, stream.name)), ctx);
  }
}

async function* readStream(
  config: HttpConfig,
  definition: HttpStream,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const incremental = stream.syncMode.read === "incremental" && definition.cursor;
  let lastCursor: JsonValue | undefined;
  if (incremental && state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { cursor?: JsonValue };
    lastCursor = data.cursor;
  }
  if (incremental && lastCursor !== undefined && definition.cursor) {
    // The cursor is injected as a query parameter by pageUrl; keep it on a mutable copy.
    (definition as HttpStream & { __cursor?: JsonValue }).__cursor = lastCursor;
  }

  let page = config.pagination.start;
  let offset = 0;
  for (let iteration = 0; iteration < config.max_pages; iteration++) {
    if (ctx.signal.aborted) throw new CancelledError();
    const url = pageUrl(config, definition, { page, offset });
    if (incremental && definition.cursor && lastCursor !== undefined) {
      url.searchParams.set(definition.cursor.param, String(lastCursor));
    }
    const payload = await fetchJson(url, config, definition, ctx);
    let records = extractRecords(payload, definition.records);
    if (records.length === 0) return;

    if (incremental && definition.cursor && lastCursor !== undefined) {
      records = records.filter((record) => {
        const value = cursorValue(record, definition.cursor!.field);
        return value === undefined || compareCursor(value, lastCursor!) > 0;
      });
      if (records.length === 0) return;
    }

    let maxCursor = lastCursor;
    if (definition.cursor) {
      for (const record of records) {
        const value = cursorValue(record, definition.cursor.field);
        if (value === undefined || value === null) continue;
        if (maxCursor === undefined || compareCursor(value, maxCursor) > 0) maxCursor = value;
      }
    }

    const batchRecords = records.map((record) => ({
      stream: stream.name,
      namespace: stream.namespace,
      data: pickFields(toJsonObject(record), stream.selectedFields),
      emittedAt: new Date().toISOString(),
    }));

    yield {
      records: batchRecords,
      state: definition.cursor
        ? { version: 1, data: { cursor: maxCursor ?? null } }
        : { version: 1, data: { page } },
    };

    if (config.pagination.type === "none") return;
    if (config.pagination.type === "page") {
      if (records.length < config.pagination.size) return;
      page += 1;
    } else if (config.pagination.type === "offset") {
      if (records.length < config.pagination.size) return;
      offset += records.length;
    } else {
      return;
    }
  }
}

export const sourceHttp: SourceConnector = {
  spec,
  check,
  discover,
  read,
};
