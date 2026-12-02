import pg from "pg";
import { z } from "zod";
import type { JsonObject, JsonSchema } from "../../core/types.ts";
import { ConnectorError } from "../../core/errors.ts";

const { Client } = pg;

export const pgConnectionSchema = z
  .object({
    url: z.string().min(1).optional(),
    host: z.string().min(1).optional(),
    port: z.number().int().min(1).max(65535).optional(),
    database: z.string().min(1).optional(),
    user: z.string().min(1).optional(),
    password: z.string().optional(),
    ssl: z.boolean().optional(),
  })
  .refine((value) => Boolean(value.url) || Boolean(value.host && value.database && value.user), {
    message: "provide either url or host, database and user",
  });

export type PgConnectionConfig = z.infer<typeof pgConnectionSchema>;

export function parsePgConnection(config: JsonObject): PgConnectionConfig {
  return pgConnectionSchema.parse(config);
}

export async function connectPg(config: PgConnectionConfig): Promise<pg.Client> {
  const client = new Client({
    connectionString: config.url,
    host: config.url ? undefined : config.host,
    port: config.url ? undefined : config.port,
    database: config.url ? undefined : config.database,
    user: config.url ? undefined : config.user,
    password: config.url ? undefined : config.password,
    ssl: config.ssl ? { rejectUnauthorized: false } : undefined,
    application_name: "gasbyte-connector",
    connectionTimeoutMillis: 10_000,
    // Keep the database's microsecond timestamp text so incremental cursors are
    // not rounded to JavaScript millisecond precision at page boundaries.
    types: {
      getTypeParser: (oid, format) => {
        if (oid === 1114 || oid === 1184) return (value: string) => value.replace(" ", "T");
        return pg.types.getTypeParser(oid, format);
      },
    },
  });
  try {
    await client.connect();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new ConnectorError("config", `could not connect to Postgres: ${message}`, { cause: error });
  }
  return client;
}

export function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

export function qualified(schema: string, table: string): string {
  return `${quoteIdent(schema)}.${quoteIdent(table)}`;
}

export function columnJsonSchema(column: {
  data_type: string;
  udt_name: string;
  is_nullable: string;
}): JsonSchema {
  const type = column.data_type.toLowerCase();
  const udt = column.udt_name.toLowerCase();
  const nullable = column.is_nullable === "YES";
  let schema: JsonSchema;
  if (udt.startsWith("_")) {
    schema = { type: "array", items: {} };
  } else if (["int2", "int4", "int8", "smallint", "integer", "bigint"].includes(type) || type === "smallint") {
    schema = { type: "integer" };
  } else if (["numeric", "decimal", "real", "double precision", "money"].includes(type)) {
    schema = { type: "number" };
  } else if (type === "boolean") {
    schema = { type: "boolean" };
  } else if (type === "json" || type === "jsonb") {
    schema = { type: "object" };
  } else if (type === "date") {
    schema = { type: "string", format: "date" };
  } else if (type.startsWith("timestamp")) {
    schema = { type: "string", format: "date-time" };
  } else if (type.startsWith("time")) {
    schema = { type: "string", format: "time" };
  } else if (type === "bytea") {
    schema = { type: "string", format: "binary" };
  } else if (type === "uuid") {
    schema = { type: "string", format: "uuid" };
  } else {
    schema = { type: "string" };
  }
  if (nullable) schema = { ...schema, type: schema.type === "object" ? ["object", "null"] : schema.type };
  return schema;
}

export function isCursorCandidate(column: { data_type: string; udt_name: string }): boolean {
  const type = column.data_type.toLowerCase();
  const udt = column.udt_name.toLowerCase();
  return (
    type === "date" ||
    type.startsWith("timestamp") ||
    ["int2", "int4", "int8", "smallint", "integer", "bigint", "numeric", "decimal", "real", "double precision"].includes(
      type,
    ) ||
    type.startsWith("timestamp") ||
    udt === "int8" ||
    udt === "int4" ||
    udt === "timestamptz" ||
    udt === "timestamp"
  );
}

export const CURSOR_NAME_PRIORITY = ["updated_at", "updated", "modified_at", "modified", "created_at", "id"];

export function sortCursorCandidates(names: string[]): string[] {
  const rank = (name: string): number => {
    const index = CURSOR_NAME_PRIORITY.indexOf(name.toLowerCase());
    return index === -1 ? CURSOR_NAME_PRIORITY.length : index;
  };
  return [...names].sort((a, b) => rank(a) - rank(b) || a.localeCompare(b));
}

/** Normalize a pg value into something the destination can insert. */
export function scalarValue(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString("base64");
  return value;
}

export function rowToJson(row: Record<string, unknown>): JsonObject {
  const out: JsonObject = {};
  for (const [key, value] of Object.entries(row)) {
    out[key] = scalarValue(value) as JsonObject[string];
  }
  return out;
}
