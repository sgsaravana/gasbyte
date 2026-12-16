import { createConnection, type Connection, type ConnectionOptions } from "mysql2/promise";
import { z } from "zod";
import type { ConnectionBudget, JsonObject, JsonSchema } from "../../core/types.ts";
import { ConnectorError } from "../../core/errors.ts";
import { connectorTlsOptions } from "../tls.ts";

export const mysqlConnectionSchema = z
  .object({
    url: z.string().min(1).optional(),
    host: z.string().min(1).optional(),
    port: z.number().int().min(1).max(65535).optional(),
    database: z.string().min(1).optional(),
    user: z.string().min(1).optional(),
    password: z.string().optional(),
    ssl: z.boolean().optional(),
    ssl_ca: z.string().min(1).optional(),
    max_connections: z.number().int().min(2).max(10_000).optional(),
  })
  .refine((value) => Boolean(value.url) || Boolean(value.host && value.database && value.user), {
    message: "provide either url or host, database and user",
  });

export type MysqlConnectionConfig = z.infer<typeof mysqlConnectionSchema>;

export function parseMysqlConnection(config: unknown): MysqlConnectionConfig {
  return mysqlConnectionSchema.parse(config);
}

function urlParts(config: MysqlConnectionConfig): URL | null {
  if (!config.url) return null;
  let url: URL;
  try {
    url = new URL(config.url);
  } catch {
    throw new ConnectorError("config", "invalid MySQL url");
  }
  if (url.protocol !== "mysql:" && url.protocol !== "mysql2:") {
    throw new ConnectorError("config", `unsupported MySQL url protocol "${url.protocol}"`);
  }
  return url;
}

/** A literal `%` in a copied URL must not turn into an unhandled URIError. */
function decodeUrlComponent(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

/** Database selected by the URL path, falling back to the database field. */
export function databaseName(config: MysqlConnectionConfig): string | undefined {
  const url = urlParts(config);
  if (url) {
    const path = url.pathname.replace(/^\/+/, "");
    if (path) return decodeUrlComponent(path);
  }
  return config.database;
}

/**
 * MySQL account notation (`'app'@'%'`, `` `app`@`%` ``, `app@%`) is a grant
 * expression, not a username. The wire protocol expects the bare username;
 * the host side is matched by the server from the client address.
 */
function mysqlUsername(value: string | undefined): string | undefined {
  if (value === undefined) return undefined;
  const trimmed = value.trim();
  const quoted = /^(['"`])([^'"`]+)\1\s*@\s*(['"`])([^'"`]+)\3$/.exec(trimmed);
  if (quoted) return quoted[2];
  const wildcard = /^([^@\s]+)@%$/.exec(trimmed);
  if (wildcard) return wildcard[1];
  return trimmed;
}

export function mysqlConnectionOptions(config: MysqlConnectionConfig): ConnectionOptions {
  const url = urlParts(config);
  const host = (url?.hostname ?? config.host)?.replace(/^\[|\]$/g, "");
  return {
    host,
    port: url?.port ? Number(url.port) : config.port,
    user: mysqlUsername(url?.username ? decodeUrlComponent(url.username) : config.user),
    password: url ? decodeUrlComponent(url.password) : config.password,
    database: databaseName(config),
    ssl: connectorTlsOptions(config),
    connectTimeout: 10_000,
    dateStrings: true,
    supportBigNumbers: true,
    bigNumberStrings: true,
    multipleStatements: false,
  };
}

/** Identity used to combine source and destination budgets for one account. */
export function mysqlAccountKey(config: MysqlConnectionConfig): string {
  const options = mysqlConnectionOptions(config);
  const host = String(options.host ?? "localhost").toLowerCase();
  const port = options.port ?? 3306;
  return `${host}:${port}/${options.user ?? ""}`;
}

/**
 * A MySQL source or destination holds one connection per active stream and
 * needs one more transiently for DDL/schema work. `max_connections` is the
 * account-wide cap the sync must fit inside.
 */
export function mysqlConnectionBudget(config: JsonObject): ConnectionBudget {
  const parsed = mysqlConnectionSchema.parse(config);
  return {
    account: mysqlAccountKey(parsed),
    maxConnections: parsed.max_connections,
    perStream: 1,
    transientConnections: 1,
  };
}

/** CDC reads all streams through one replication connection. */
export function mysqlCdcConnectionBudget(config: JsonObject): ConnectionBudget {
  const parsed = mysqlConnectionSchema.parse(config);
  return {
    account: mysqlAccountKey(parsed),
    maxConnections: parsed.max_connections,
    fixedConnections: 1,
    perStream: 0,
    transientConnections: 1,
  };
}

export const DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS = 300_000;
const MAX_CONNECTOR_STATEMENT_TIMEOUT_MS = 2_147_483_647;

/** Session MAX_EXECUTION_TIME shared by MySQL connectors. */
export function connectorStatementTimeoutMs(
  raw: string | undefined = process.env.GASBYTE_CONNECTOR_STATEMENT_TIMEOUT_MS,
): number {
  if (raw === undefined || raw.trim() === "") return DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) return DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS;
  return Math.min(Math.max(Math.floor(value), 1), MAX_CONNECTOR_STATEMENT_TIMEOUT_MS);
}

export async function connectMysql(config: MysqlConnectionConfig): Promise<Connection> {
  let connection: Connection;
  try {
    connection = await createConnection(mysqlConnectionOptions(config));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (!/access denied for user/i.test(message)) {
      throw new ConnectorError("config", `could not connect to MySQL: ${message}`, { cause: error });
    }

    let user = "the configured user";
    try {
      const resolved = mysqlConnectionOptions(config).user;
      if (typeof resolved === "string" && resolved !== "") user = `"${resolved}"`;
    } catch {
      // The URL error is reported below; the username is only diagnostic.
    }
    throw new ConnectorError(
      "config",
      `could not connect to MySQL: ${message}. The "@host" in the error is the client address chosen by the server, not part of the username. ` +
        `Ensure MySQL has an account for ${user} from that address or '%'. For ProxySQL, ensure a mysql_users row for ` +
        `${user} exists and is loaded with LOAD MYSQL USERS TO RUNTIME.`,
      { cause: error },
    );
  }
  try {
    // MAX_EXECUTION_TIME is MySQL-only and can be missing on MariaDB, older
    // servers, or ProxySQL; the timeout is best effort.
    await connection.query(`set session MAX_EXECUTION_TIME = ${connectorStatementTimeoutMs()}`);
  } catch {
    // Unsupported or insufficient privilege; keep the connection usable.
  }
  return connection;
}

export function quoteIdent(name: string): string {
  if (name.includes("\u0000")) throw new ConnectorError("config", "identifier contains a NUL byte");
  return `\`${name.replaceAll("`", "``")}\``;
}

export function qualified(schema: string, table: string): string {
  return `${quoteIdent(schema)}.${quoteIdent(table)}`;
}

const INTEGER_TYPES: Record<string, true> = {
  tinyint: true,
  smallint: true,
  mediumint: true,
  int: true,
  integer: true,
  bigint: true,
  year: true,
};
const NUMBER_TYPES: Record<string, true> = {
  decimal: true,
  numeric: true,
  float: true,
  double: true,
  real: true,
};
const BINARY_TYPES: Record<string, true> = {
  binary: true,
  varbinary: true,
  tinyblob: true,
  blob: true,
  mediumblob: true,
  longblob: true,
  bit: true,
  geometry: true,
  point: true,
  linestring: true,
  polygon: true,
  multipoint: true,
  multilinestring: true,
  multipolygon: true,
  geometrycollection: true,
};

export function columnJsonSchema(column: {
  data_type: string;
  column_type?: string;
  is_nullable: string;
}): JsonSchema {
  const dataType = column.data_type.toLowerCase();
  const nullable = column.is_nullable.toUpperCase() === "YES";
  let schema: JsonSchema;
  if (INTEGER_TYPES[dataType]) {
    schema = { type: "integer" };
  } else if (NUMBER_TYPES[dataType]) {
    schema = { type: "number" };
  } else if (dataType === "json") {
    schema = { type: "object" };
  } else if (dataType === "date") {
    schema = { type: "string", format: "date" };
  } else if (dataType === "datetime" || dataType === "timestamp") {
    schema = { type: "string", format: "date-time" };
  } else if (dataType === "time") {
    schema = { type: "string", format: "time" };
  } else if (BINARY_TYPES[dataType]) {
    schema = { type: "string", format: "binary" };
  } else if (dataType === "boolean" || dataType === "bool") {
    schema = { type: "boolean" };
  } else {
    schema = { type: "string" };
  }
  if (nullable) {
    const types = Array.isArray(schema.type) ? schema.type : schema.type ? [schema.type] : [];
    schema = { ...schema, type: [...types, "null"] };
  }
  return schema;
}

export function isCursorCandidate(column: { data_type: string }): boolean {
  const dataType = column.data_type.toLowerCase();
  return (
    Boolean(INTEGER_TYPES[dataType]) ||
    Boolean(NUMBER_TYPES[dataType]) ||
    ["date", "datetime", "timestamp", "time"].includes(dataType)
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
