import pg from "pg";
import { z } from "zod";
import type { JsonObject, JsonSchema } from "../../core/types.ts";
import { CancelledError, ConnectorError } from "../../core/errors.ts";
import { connectorTlsOptions } from "../tls.ts";

const { Client } = pg;

const pgClientFailures = new WeakMap<pg.Client, Error>();

function trackPgClientErrors(client: pg.Client): void {
  client.on("error", (error: unknown) => {
    if (!pgClientFailures.has(client)) {
      pgClientFailures.set(client, error instanceof Error ? error : new Error(String(error)));
    }
  });
}

/** True once pg has observed a connection-level error and stopped accepting queries. */
export function isPgClientBroken(client: pg.Client): boolean {
  if (pgClientFailures.has(client)) return true;
  // pg has no public queryable accessor; connection errors set its private flag.
  const internals = client as unknown as { _queryable?: boolean };
  return internals._queryable === false;
}

/** Connection loss errors are safe to retry for read-only queries on a fresh connection. */
export function isPgConnectionLost(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const code = "code" in error ? error.code : undefined;
  if (
    typeof code === "string" &&
    [
      "ECONNRESET",
      "ECONNREFUSED",
      "ETIMEDOUT",
      "EPIPE",
      "EAI_AGAIN",
      "ENOTFOUND",
      "EHOSTUNREACH",
      "57P01",
      "57P02",
      "57P03",
      "53300",
      "08000",
      "08003",
      "08006",
    ].includes(code)
  ) {
    return true;
  }
  const message = error.message.toLowerCase();
  return (
    message.includes("connection terminated") ||
    message.includes("connection error") ||
    message.includes("connection closed") ||
    message.includes("connection lost") ||
    message.includes("connection reset") ||
    message.includes("not queryable") ||
    message.includes("socket hang up") ||
    message.includes("terminating connection") ||
    message.includes("server closed the connection")
  );
}

export const pgConnectionSchema = z
  .object({
    url: z.string().min(1).optional(),
    host: z.string().min(1).optional(),
    port: z.number().int().min(1).max(65535).optional(),
    database: z.string().min(1).optional(),
    user: z.string().min(1).optional(),
    password: z.string().optional(),
    ssl: z.boolean().optional(),
    ssl_ca: z.string().min(1).optional(),
  })
  .refine((value) => Boolean(value.url) || Boolean(value.host && value.database && value.user), {
    message: "provide either url or host, database and user",
  });

export type PgConnectionConfig = z.infer<typeof pgConnectionSchema>;

export function parsePgConnection(config: JsonObject): PgConnectionConfig {
  return pgConnectionSchema.parse(config);
}

export const DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS = 300_000;
const MAX_CONNECTOR_STATEMENT_TIMEOUT_MS = 2_147_483_647;

/** Server and client query timeout shared by Postgres and MySQL connectors. */
export function connectorStatementTimeoutMs(
  raw: string | undefined = process.env.GASBYTE_CONNECTOR_STATEMENT_TIMEOUT_MS,
): number {
  if (raw === undefined || raw.trim() === "") return DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) return DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS;
  return Math.min(Math.max(Math.floor(value), 1), MAX_CONNECTOR_STATEMENT_TIMEOUT_MS);
}

export async function connectPg(
  config: PgConnectionConfig,
  options: { statementTimeoutMs?: number } = {},
): Promise<pg.Client> {
  const statementTimeoutMs = options.statementTimeoutMs ?? connectorStatementTimeoutMs();
  const client = new Client({
    connectionString: config.url,
    host: config.url ? undefined : config.host,
    port: config.url ? undefined : config.port,
    database: config.url ? undefined : config.database,
    user: config.url ? undefined : config.user,
    password: config.url ? undefined : config.password,
    ssl: connectorTlsOptions(config),
    application_name: "gasbyte-connector",
    connectionTimeoutMillis: 10_000,
    statement_timeout: statementTimeoutMs,
    query_timeout: Math.min(statementTimeoutMs + 5_000, MAX_CONNECTOR_STATEMENT_TIMEOUT_MS),
    // Keep the database's microsecond timestamp text so incremental cursors are
    // not rounded to JavaScript millisecond precision at page boundaries.
    types: {
      getTypeParser: (oid, format) => {
        if (oid === 1114 || oid === 1184) return (value: string) => value.replace(" ", "T");
        return pg.types.getTypeParser(oid, format);
      },
    },
  });
  // Without a listener, an error event on an idle pg client crashes the process
  // instead of failing the query or letting the connector reconnect.
  trackPgClientErrors(client);
  try {
    await client.connect();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    const transient = isPgConnectionLost(error) || message.toLowerCase().includes("timeout");
    throw new ConnectorError(transient ? "transient" : "config", `could not connect to Postgres: ${message}`, {
      cause: error,
    });
  }
  return client;
}

/**
 * Destroy an in-flight pg client when the signal aborts. Returns a cleanup
 * function that removes the abort listener without closing the client.
 */
export function bindPgAbort(client: pg.Client, signal?: AbortSignal): () => void {
  if (!signal) return () => undefined;
  const abort = (): void => {
    try {
      const ended = client.end();
      if (ended && typeof (ended as Promise<unknown>).catch === "function") {
        void (ended as Promise<unknown>).catch(() => undefined);
      }
    } catch {
      // The client may already be closed; fall through to socket teardown.
    }
    const internals = client as unknown as {
      connection?: { stream?: { destroy?: () => void; destroyed?: boolean } };
    };
    const stream = internals.connection?.stream;
    try {
      if (stream && typeof stream.destroy === "function" && !stream.destroyed) stream.destroy();
    } catch {
      // Best effort teardown.
    }
  };
  if (signal.aborted) {
    abort();
    return () => undefined;
  }
  signal.addEventListener("abort", abort, { once: true });
  return () => signal.removeEventListener("abort", abort);
}

export interface PgQueryable {
  query<T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    values?: unknown[],
  ): Promise<pg.QueryResult<T>>;
}

/**
 * Long-lived read-only client that reconnects when the database or a proxy
 * drops the connection between batches. Queries are retried once on a fresh
 * connection after a connection loss; callers must only run reads through it.
 */
export class PgQuerySession implements PgQueryable {
  private client: pg.Client | null = null;
  private detach: (() => void) | null = null;
  private broken = false;
  private closed = false;
  private readonly signal: AbortSignal | undefined;

  constructor(
    private readonly config: PgConnectionConfig,
    options: { signal?: AbortSignal } = {},
  ) {
    this.signal = options.signal;
  }

  private async open(): Promise<pg.Client> {
    if (this.closed) throw new ConnectorError("platform", "Postgres session is closed");
    if (this.signal?.aborted) throw new CancelledError();
    const current = this.client;
    if (current && !this.broken && !isPgClientBroken(current)) return current;
    if (current) await this.drop(current);
    const client = await connectPg(this.config);
    if (this.closed || this.signal?.aborted) {
      await client.end().catch(() => undefined);
      if (this.signal?.aborted) throw new CancelledError();
      throw new ConnectorError("platform", "Postgres session is closed");
    }
    this.client = client;
    this.broken = false;
    this.detach = bindPgAbort(client, this.signal);
    return client;
  }

  private async drop(client: pg.Client): Promise<void> {
    this.detach?.();
    this.detach = null;
    if (this.client === client) this.client = null;
    this.broken = false;
    await client.end().catch(() => undefined);
  }

  async query<T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    values: unknown[] = [],
  ): Promise<pg.QueryResult<T>> {
    for (let attempt = 0; ; attempt += 1) {
      const client = await this.open();
      try {
        return await client.query<T>(text, values as never[]);
      } catch (error) {
        if (this.signal?.aborted) throw new CancelledError();
        if (attempt === 0 && isPgConnectionLost(error)) {
          this.broken = true;
          await this.drop(client);
          continue;
        }
        throw error;
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    const client = this.client;
    if (client) await this.drop(client);
    this.detach?.();
    this.detach = null;
  }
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
