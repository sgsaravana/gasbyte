import { z } from "zod";
import type { ConnectorSpec, JsonValue } from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";

const paginationSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("none") }),
  z.object({
    type: z.literal("page"),
    param: z.string().default("page"),
    start: z.number().int().min(0).default(1),
    size_param: z.string().optional(),
    size: z.number().int().min(1).max(1000).default(100),
  }),
  z.object({
    type: z.literal("offset"),
    param: z.string().default("offset"),
    size_param: z.string().optional(),
    size: z.number().int().min(1).max(1000).default(100),
  }),
  z.object({
    type: z.literal("cursor"),
    param: z.string().min(1),
    next: z.string().min(1),
    size_param: z.string().optional(),
    size: z.number().int().min(1).max(1000).default(100),
  }),
  z.object({ type: z.literal("link_header") }),
]);

export const manifestStreamSchema = z.object({
  name: z.string().min(1),
  namespace: z.string().min(1).default("main"),
  path: z.string().min(1),
  method: z.enum(["GET", "POST"]).default("GET"),
  body: z.unknown().optional(),
  records: z.string().min(1).default("$[*]"),
  primary_key: z.array(z.string()).default([]),
  cursor: z
    .object({
      field: z.string().min(1),
      param: z.string().min(1),
      type: z.enum(["string", "number", "date-time"]).default("string"),
    })
    .optional(),
  pagination: paginationSchema.default({ type: "none" }),
  query: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).default({}),
  headers: z.record(z.string(), z.string()).default({}),
  schema: z.record(z.string(), z.unknown()).optional(),
});

const authSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("none") }),
  z.object({ type: z.literal("bearer"), token: z.string().min(1) }),
  z.object({ type: z.literal("basic"), username: z.string(), password: z.string() }),
  z.object({
    type: z.literal("api_key"),
    name: z.string().min(1),
    value: z.string().min(1),
    in: z.enum(["header", "query"]).default("header"),
  }),
  z.object({
    type: z.literal("oauth2"),
    token_url: z.string().min(1),
    client_id: z.string().min(1),
    client_secret: z.string().min(1),
    scopes: z.array(z.string()).default([]),
    audience: z.string().optional(),
  }),
]);

export const manifestSchema = z.object({
  manifest_version: z.literal("1").default("1"),
  name: z.string().regex(/^[a-z0-9][a-z0-9-]*$/, "lowercase letters, digits and dashes"),
  version: z.string().min(1).default("0.1.0"),
  actor_type: z.literal("source").default("source"),
  description: z.string().optional(),
  documentation_url: z.string().optional(),
  connection_specification: z.record(z.string(), z.unknown()).default({ type: "object", properties: {} }),
  base_url: z.string().optional(),
  auth: authSchema.default({ type: "none" }),
  streams: z.array(manifestStreamSchema).min(1),
  max_pages: z.number().int().min(1).max(10_000).default(1_000),
  timeout_ms: z.number().int().min(100).max(120_000).default(30_000),
  rate_limit_per_minute: z.number().int().min(1).max(100_000).optional(),
});

export type Manifest = z.infer<typeof manifestSchema>;
export type ManifestStream = z.infer<typeof manifestStreamSchema>;
export type ManifestAuth = z.infer<typeof authSchema>;
export type Pagination = z.infer<typeof paginationSchema>;

export function parseManifest(input: unknown): Manifest {
  const parsed = manifestSchema.safeParse(input);
  if (!parsed.success) {
    throw new ConnectorError(
      "config",
      `invalid connector manifest: ${parsed.error.issues.map((issue) => `${issue.path.join(".")}: ${issue.message}`).join("; ")}`,
    );
  }
  const manifest = parsed.data;
  const names = new Set<string>();
  for (const stream of manifest.streams) {
    const key = `${stream.namespace}.${stream.name}`;
    if (names.has(key)) throw new ConnectorError("config", `duplicate stream ${key}`);
    names.add(key);
    if (stream.schema) {
      const properties = (stream.schema as { properties?: Record<string, unknown> }).properties ?? {};
      if (stream.cursor && !(stream.cursor.field in properties)) {
        throw new ConnectorError("config", `stream ${stream.name}: cursor field "${stream.cursor.field}" is not in schema`);
      }
      for (const field of stream.primary_key) {
        if (!(field in properties)) {
          throw new ConnectorError("config", `stream ${stream.name}: primary key "${field}" is not in schema`);
        }
      }
    }
  }
  return manifest;
}

export function manifestToSpec(manifest: Manifest): ConnectorSpec {
  const hasCursor = manifest.streams.some((stream) => stream.cursor);
  return {
    name: manifest.name,
    actorType: "source",
    version: manifest.version,
    protocolVersion: "0.1",
    documentationUrl: manifest.documentation_url,
    description: manifest.description,
    supportLevel: "custom",
    connectionSpecification: manifest.connection_specification as ConnectorSpec["connectionSpecification"],
    capabilities: {
      readModes: hasCursor ? ["full_refresh", "incremental"] : ["full_refresh"],
      transport: ["stdio"],
    },
  };
}

export interface TemplateContext {
  config: Record<string, JsonValue>;
  page?: number;
  offset?: number;
  cursor?: JsonValue;
  stream?: { name: string; namespace: string };
}

export function valueAt(value: unknown, path: string): unknown {
  let node: unknown = value;
  for (const part of path.split(".")) {
    if (node === null || typeof node !== "object" || Array.isArray(node)) return undefined;
    node = (node as Record<string, unknown>)[part];
  }
  return node;
}

export function renderTemplate(template: string, context: TemplateContext): string {
  return template.replace(/\{\{\s*([A-Za-z0-9_.]+)\s*\}\}/g, (_match, path: string) => {
    const value = valueAt(context, path);
    if (value === undefined || value === null) {
      throw new ConnectorError("config", `manifest references missing value "{{ ${path} }}"`);
    }
    if (typeof value === "object") return JSON.stringify(value);
    return String(value);
  });
}

export function renderValue(value: unknown, context: TemplateContext): unknown {
  if (typeof value === "string") return renderTemplate(value, context);
  if (Array.isArray(value)) return value.map((item) => renderValue(item, context));
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [key, item] of Object.entries(value)) out[key] = renderValue(item, context);
    return out;
  }
  return value;
}
