import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { Connection, RowDataPacket } from "mysql2/promise";
import type {
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  DestinationConnector,
  JsonObject,
  JsonSchema,
  JsonValue,
  RecordMessage,
} from "../core/types.ts";
import { CancelledError, ConnectorError } from "../core/errors.ts";
import { pickFields } from "../core/json.ts";
import { safeTableName } from "../core/catalog.ts";
import {
  connectMysql,
  databaseName,
  mysqlConnectionBudget,
  mysqlConnectionSchema,
  qualified,
  quoteIdent,
  type MysqlConnectionConfig,
} from "./mysql/common.ts";

const destinationConfigSchema = mysqlConnectionSchema.and(
  z.object({
    schema: z.string().min(1).optional(),
    prefix: z.string().default(""),
    batch_size: z.number().int().min(1).max(10000).default(1000),
    write_raw: z.boolean().default(true),
    set_based_writes: z.boolean().default(true),
  }),
);

type DestinationConfig = z.infer<typeof destinationConfigSchema>;

const MAX_PARAMS = 60_000;

const spec: ConnectorSpec = {
  name: "destination-mysql",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "MySQL database destination",
  supportLevel: "certified",
  connectionSpecification: {
    type: "object",
    properties: {
      url: { type: "string", description: "mysql://user:pass@host:3306/db" },
      host: { type: "string" },
      port: { type: "integer", default: 3306 },
      database: { type: "string" },
      user: { type: "string", description: "Bare username; grant it for '%' or the client address. Do not append @host." },
      password: { type: "string", format: "password" },
      ssl: { type: "boolean", default: false },
      ssl_ca: {
        type: "string",
        format: "multiline",
        title: "SSL CA certificate",
        description:
          "PEM-encoded CA certificate used to verify the database server certificate. Setting it enables SSL verification with that CA.",
      },
      max_connections: {
        type: "integer",
        minimum: 2,
        title: "Max connections",
        description:
          "Maximum simultaneous MySQL connections this destination may use during a sync. When set, it overrides the app's default stream concurrency; leave it empty to use the default. Set it below the account's MAX_USER_CONNECTIONS. If the source uses the same account, set the budget on both; Gasbyte combines them and reserves one connection for DDL. Worker concurrency multiplies this budget.",
      },
      schema: { type: "string", description: "Destination database; defaults to the connection database" },
      prefix: { type: "string", default: "" },
      batch_size: { type: "integer", default: 1000 },
      write_raw: {
        type: "boolean",
        title: "Write raw rows",
        default: true,
        description: "Insert each source record into the _raw table; disable to skip an extra write per row",
      },
      set_based_writes: {
        type: "boolean",
        title: "Set-based writes",
        default: true,
        description: "Use JSON_TABLE record sets instead of parameterized multi-row inserts",
      },
    },
    required: [],
  },
  capabilities: {
    writeModes: ["append", "overwrite", "append_deduped", "overwrite_deduped"],
    transport: ["stdio"],
  },
};

export function parseMysqlDestinationConfig(config: JsonObject): DestinationConfig {
  return destinationConfigSchema.parse(config);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw new CancelledError();
}

/** Destroy the socket on cancellation so an in-flight query rejects promptly. */
function attachAbort(client: Connection, signal: AbortSignal | undefined): () => void {
  if (!signal) return () => undefined;
  const onAbort = (): void => {
    if ("connection" in client) {
      const core = client.connection;
      if (core && typeof core === "object" && "stream" in core) {
        const stream = core.stream;
        if (stream && typeof stream === "object" && "destroy" in stream && typeof stream.destroy === "function") {
          stream.destroy();
        }
      }
    }
    try {
      client.destroy();
    } catch {
      // The connection is already closed.
    }
  };
  if (signal.aborted) {
    onAbort();
    return () => undefined;
  }
  signal.addEventListener("abort", onAbort, { once: true });
  return () => signal.removeEventListener("abort", onAbort);
}

function targetDatabase(config: DestinationConfig): string {
  const database = config.schema ?? databaseName(config);
  if (!database) {
    throw new ConnectorError("config", "provide a destination database (schema or a database in the connection)");
  }
  return database;
}

function tableNames(
  config: DestinationConfig,
  stream: ConfiguredStream,
): { schema: string; table: string; raw: string; history: string } {
  const base = safeTableName(`${config.prefix}${stream.name}`);
  return { schema: targetDatabase(config), table: base, raw: `_raw_${base}`, history: `${base}__history` };
}

type StreamSelector = string | { namespace?: string; stream: string };

/** Resolve the typed destination table for a stream without connecting. */
export function destinationTableName(
  config: JsonObject,
  stream: StreamSelector,
): { schema: string; table: string } {
  const parsed = parseMysqlDestinationConfig(config);
  const name = typeof stream === "string" ? stream : stream.stream;
  return { schema: targetDatabase(parsed), table: safeTableName(`${parsed.prefix}${name}`) };
}

/** Stable identity of the destination table a stream writes to. */
export function resolveTarget(config: JsonObject, stream: ConfiguredStream): string {
  const names = tableNames(parseMysqlDestinationConfig(config), stream);
  return `${names.schema}.${names.table}`;
}

export function mysqlSqlType(schema: JsonSchema): string {
  const type = Array.isArray(schema.type) ? schema.type.find((entry) => entry !== "null") : schema.type;
  switch (type) {
    case "integer":
      return "bigint";
    case "number":
      return "double";
    case "boolean":
      return "tinyint(1)";
    case "object":
    case "array":
      return "json";
    case "string":
      if (schema.format === "date-time") return "datetime(6)";
      if (schema.format === "date") return "date";
      if (schema.format === "time") return "time(6)";
      return "longtext";
    default:
      return "longtext";
  }
}

export function mysqlDateTimeString(value: string): string {
  // MySQL sources hand over timezone-less DATETIME strings; keep them as-is instead of
  // reinterpreting them in the process timezone.
  if (/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?$/.test(value)) return value.replace("T", " ");
  const date = new Date(value);
  if (!Number.isNaN(date.getTime())) return date.toISOString().slice(0, 23).replace("T", " ");
  return value.replace("T", " ").replace(/Z$/, "");
}

export function mysqlUpsertClause(
  columns: string[],
  primaryKey: string[],
  deleted: boolean,
  source?: (column: string) => string,
): string {
  const incoming = (column: string): string =>
    source ? source(column) : `values(${quoteIdent(column)})`;
  const guard = `${incoming("_extracted_at")} >= ${quoteIdent("_extracted_at")}`;
  const assignments = columns
    .filter((column) => !primaryKey.includes(column))
    .map((column) => `${quoteIdent(column)} = if(${guard}, ${incoming(column)}, ${quoteIdent(column)})`);
  assignments.push(`${quoteIdent("_meta")} = if(${guard}, ${incoming("_meta")}, ${quoteIdent("_meta")})`);
  assignments.push(`${quoteIdent("_deleted")} = if(${guard}, ${deleted ? "true" : "false"}, ${quoteIdent("_deleted")})`);
  assignments.push(
    `${quoteIdent("_deleted_at")} = if(${guard}, ${deleted ? incoming("_deleted_at") : "null"}, ${quoteIdent("_deleted_at")})`,
  );
  // Assigned last so the guard compares against the previously stored timestamp.
  assignments.push(
    `${quoteIdent("_extracted_at")} = greatest(${quoteIdent("_extracted_at")}, ${incoming("_extracted_at")})`,
  );
  return `on duplicate key update ${assignments.join(", ")}`;
}

async function existingColumns(client: Connection, schema: string, table: string): Promise<Set<string>> {
  const [rows] = await client.query<RowDataPacket[]>(
    `select column_name from information_schema.columns where table_schema = ? and table_name = ?`,
    [schema, table],
  );
  // MySQL 8 exposes information_schema labels in the server's column case.
  return new Set(rows.map((row) => String(Object.values(row)[0])));
}

async function addMissingColumns(
  client: Connection,
  schema: string,
  table: string,
  definitions: Array<{ name: string; type: string }>,
): Promise<void> {
  const existing = await existingColumns(client, schema, table);
  const missing = definitions.filter((definition) => !existing.has(definition.name));
  if (missing.length === 0) return;
  await client.query(
    `alter table ${qualified(schema, table)}
       ${missing.map((definition) => `add column ${quoteIdent(definition.name)} ${definition.type}`).join(", ")}`,
  );
}

async function ensureDatabase(client: Connection, schema: string): Promise<void> {
  const [rows] = await client.query<RowDataPacket[]>(
    "select schema_name from information_schema.schemata where schema_name = ?",
    [schema],
  );
  if (rows.length === 0) {
    await client.query(`create database ${quoteIdent(schema)} character set utf8mb4`);
  }
}

async function ensureTables(client: Connection, config: DestinationConfig, stream: ConfiguredStream): Promise<void> {
  const names = tableNames(config, stream);
  const allColumns = Object.keys(stream.jsonSchema.properties ?? {});
  const columns = stream.selectedFields
    ? allColumns.filter((column) => stream.selectedFields!.includes(column))
    : allColumns;
  if (columns.length === 0) throw new ConnectorError("schema", `stream ${stream.name} has no selected columns`);

  await ensureDatabase(client, names.schema);

  const definitions = columns.map((column) => ({
    name: column,
    type: mysqlSqlType(stream.jsonSchema.properties?.[column] ?? {}),
  }));
  const typedDefinitions = definitions.map((definition) => `${quoteIdent(definition.name)} ${definition.type}`).join(", ");
  const metadataDefinitions = [
    { name: "_extracted_at", type: "datetime(6) null" },
    { name: "_meta", type: "json null" },
    { name: "_deleted", type: "tinyint(1) not null default 0" },
    { name: "_deleted_at", type: "datetime(6) null" },
  ];

  await client.query(
    `create table if not exists ${qualified(names.schema, names.table)} (
       ${typedDefinitions},
       ${quoteIdent("_extracted_at")} datetime(6) not null,
       ${quoteIdent("_meta")} json not null,
       ${quoteIdent("_deleted")} tinyint(1) not null default 0,
       ${quoteIdent("_deleted_at")} datetime(6) null
     ) engine=InnoDB default charset=utf8mb4`,
  );
  await addMissingColumns(client, names.schema, names.table, [...definitions, ...metadataDefinitions]);

  if (config.write_raw) {
    await client.query(
      `create table if not exists ${qualified(names.schema, names.raw)} (
         ${quoteIdent("_raw_id")} char(36) not null primary key,
         ${quoteIdent("_extracted_at")} datetime(6) not null,
         ${quoteIdent("_data")} json not null
       ) engine=InnoDB default charset=utf8mb4`,
    );
  }

  await client.query(
    `create table if not exists ${qualified(names.schema, names.history)} (
       ${typedDefinitions},
       ${quoteIdent("_extracted_at")} datetime(6) not null
     ) engine=InnoDB default charset=utf8mb4`,
  );
  await addMissingColumns(client, names.schema, names.history, definitions);

  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const indexName = safeTableName(`pk_${names.table}`).slice(0, 64);
  const [indexes] = await client.query<RowDataPacket[]>(
    `select index_name from information_schema.statistics
     where table_schema = ? and table_name = ? and index_name = ? limit 1`,
    [names.schema, names.table, indexName],
  );
  const exists = indexes.length > 0;
  if (dedupe && primaryKey.length > 0 && !exists) {
    await client.query(
      `create unique index ${quoteIdent(indexName)}
         on ${qualified(names.schema, names.table)} (${primaryKey.map(quoteIdent).join(", ")})`,
    );
  } else if ((!dedupe || primaryKey.length === 0) && exists) {
    await client.query(`drop index ${quoteIdent(indexName)} on ${qualified(names.schema, names.table)}`);
  }
}

interface Coerced {
  value: unknown;
  error?: string;
}

function coerceValue(schema: JsonSchema, value: JsonValue | undefined): Coerced {
  if (value === null || value === undefined) return { value: null };
  const types = Array.isArray(schema.type) ? schema.type : schema.type ? [schema.type] : [];
  if (types.includes("object")) {
    if (typeof value === "object") return { value: JSON.stringify(value) };
    if (typeof value === "string") {
      try {
        JSON.parse(value);
        return { value };
      } catch {
        return { value: null, error: "expected a JSON object" };
      }
    }
    return { value: null, error: "expected a JSON object" };
  }
  if (types.includes("array")) {
    if (Array.isArray(value)) return { value: JSON.stringify(value) };
    return { value: null, error: "expected a JSON array" };
  }
  if (types.includes("integer")) {
    if (typeof value === "number" && Number.isInteger(value)) return { value };
    if (typeof value === "string" && /^-?\d+$/.test(value)) return { value };
    return { value: null, error: "expected an integer" };
  }
  if (types.includes("number")) {
    if (typeof value === "number" && Number.isFinite(value)) return { value };
    if (typeof value === "string" && value.trim() !== "" && Number.isFinite(Number(value))) {
      return { value };
    }
    return { value: null, error: "expected a number" };
  }
  if (types.includes("boolean")) {
    if (typeof value === "boolean") return { value };
    if (value === "true" || value === "false") return { value: value === "true" };
    return { value: null, error: "expected a boolean" };
  }
  if (types.includes("string") || types.length === 0) {
    if (typeof value === "number" || typeof value === "boolean") return { value: String(value) };
    if (typeof value !== "string") return { value: null, error: "expected a string" };
    if (schema.format === "date-time") return { value: mysqlDateTimeString(value) };
    if (schema.format === "date") return { value: value.slice(0, 10) };
    if (schema.format === "time") {
      const time = value.includes("T") ? value.slice(value.indexOf("T") + 1) : value;
      return { value: time.replace(/Z$/, "") };
    }
    return { value };
  }
  return { value: JSON.stringify(value) };
}

function chunk<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let index = 0; index < items.length; index += size) chunks.push(items.slice(index, index + size));
  return chunks;
}

async function writeBatchLegacy(
  client: Connection,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  throwIfAborted(ctx.signal);
  const names = tableNames(config, stream);
  const allColumns = Object.keys(stream.jsonSchema.properties ?? {});
  const columns = stream.selectedFields
    ? allColumns.filter((column) => stream.selectedFields!.includes(column))
    : allColumns;
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;

  const rowsPerStatement = Math.max(1, Math.floor(MAX_PARAMS / (columns.length + 3)));
  const batches = chunk(records, Math.min(rowsPerStatement, ctx.batchSize ?? config.batch_size));

  try {
    await client.beginTransaction();
    throwIfAborted(ctx.signal);
    for (const batch of batches) {
      throwIfAborted(ctx.signal);
      if (config.write_raw) {
        const rawParams: unknown[] = [];
        const rawTuples: string[] = [];
        for (const record of batch) {
          rawTuples.push("(?, ?, ?)");
          rawParams.push(randomUUID(), mysqlDateTimeString(record.emittedAt), JSON.stringify(record.data));
        }
        await client.query(
          `insert into ${qualified(names.schema, names.raw)}
             (${quoteIdent("_raw_id")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_data")})
           values ${rawTuples.join(", ")}`,
          rawParams,
        );
      }

      const normal = batch.filter((record) => record.meta?.deleted !== true);
      const deleted = batch.filter((record) => record.meta?.deleted === true);
      const typedParams: unknown[] = [];
      const historyParams: unknown[] = [];
      const typedTuples: string[] = [];
      const historyTuples: string[] = [];
      for (const record of normal) {
        const data = stream.selectedFields ? pickFields(record.data, stream.selectedFields) : record.data;
        const errors: Array<{ field: string; message: string }> = [];
        const values: unknown[] = [];
        for (const column of columns) {
          const coerced = coerceValue(stream.jsonSchema.properties?.[column] ?? {}, data[column]);
          if (coerced.error) errors.push({ field: column, message: coerced.error });
          values.push(coerced.value);
        }
        typedParams.push(
          ...values,
          mysqlDateTimeString(record.emittedAt),
          errors.length > 0 ? JSON.stringify({ errors }) : "{}",
        );
        typedTuples.push(`(${columns.map(() => "?").join(", ")}, ?, ?)`);

        historyParams.push(...values, mysqlDateTimeString(record.emittedAt));
        historyTuples.push(`(${columns.map(() => "?").join(", ")}, ?)`);
      }

      if (normal.length > 0) {
        const typedColumns = `${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_meta")}`;
        const conflict = dedupe && primaryKey.length > 0 ? mysqlUpsertClause(columns, primaryKey, false) : "";
        await client.query(
          `insert into ${qualified(names.schema, names.table)} (${typedColumns})
           values ${typedTuples.join(", ")} ${conflict}`,
          typedParams,
        );
        if (writeHistory) {
          const historyColumns = `${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")}`;
          await client.query(
            `insert into ${qualified(names.schema, names.history)} (${historyColumns})
             values ${historyTuples.join(", ")}`,
            historyParams,
          );
        }
      }

      if (deleted.length > 0 && primaryKey.length > 0 && (stream.deleteMode ?? "soft") !== "ignore") {
        for (const record of deleted) {
          const pkValues = primaryKey.map((column) => record.data[column] ?? null);
          if ((stream.deleteMode ?? "soft") === "hard") {
            const where = primaryKey.map((column) => `${quoteIdent(column)} = ?`).join(" and ");
            await client.query(`delete from ${qualified(names.schema, names.table)} where ${where}`, pkValues);
            continue;
          }
          const values = columns.map((column) => (primaryKey.includes(column) ? (record.data[column] ?? null) : null));
          const placeholders = columns.map(() => "?").join(", ");
          const conflict =
            dedupe && primaryKey.length > 0 ? mysqlUpsertClause(columns, primaryKey, true) : "";
          await client.query(
            `insert into ${qualified(names.schema, names.table)}
               (${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")},
                ${quoteIdent("_meta")}, ${quoteIdent("_deleted")}, ${quoteIdent("_deleted_at")})
             values (${placeholders}, ?, ?, true, ?) ${conflict}`,
            [...values, mysqlDateTimeString(record.emittedAt), JSON.stringify({ deleted: true }), mysqlDateTimeString(record.emittedAt)],
          );
        }
      }
    }
    throwIfAborted(ctx.signal);
    await client.commit();
  } catch (error) {
    await client.rollback().catch(() => undefined);
    if (ctx.signal.aborted) throw new CancelledError();
    throw error;
  }
}

const SET_BASED_MAX_ROWS = 10_000;
const jsonTableSupport = new WeakMap<ConnectorContext, boolean>();

function supportsJsonTable(version: string): boolean {
  if (/mariadb/i.test(version)) return false;
  const match = /^(\d+)\.(\d+)\.(\d+)/.exec(version);
  if (!match) return false;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3]);
  return major > 8 || (major === 8 && (minor > 0 || patch >= 4));
}

export function jsonPath(name: string): string {
  if (name.includes("\u0000")) throw new ConnectorError("config", "identifier contains a NUL byte");
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return `$.${name}`;
  return `$."${name.replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
}

/** Escape a value for a MySQL single-quoted string literal. */
function mysqlStringLiteral(value: string): string {
  return `'${value.replaceAll("\\", "\\\\").replaceAll("'", "''")}'`;
}

export function jsonTableSource(columns: Array<{ name: string; type: string }>): string {
  const definitions = columns
    .map((column) => `${quoteIdent(column.name)} ${column.type} path ${mysqlStringLiteral(jsonPath(column.name))}`)
    .join(", ");
  return `json_table(?, '$[*]' columns (${definitions})) as jt`;
}

function jsonColumnValue(type: string, value: unknown): unknown {
  if (type === "json" && typeof value === "string") {
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }
  return value;
}

async function writeBatchSetBased(
  client: Connection,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  throwIfAborted(ctx.signal);
  const names = tableNames(config, stream);
  const allColumns = Object.keys(stream.jsonSchema.properties ?? {});
  const columns = stream.selectedFields
    ? allColumns.filter((column) => stream.selectedFields!.includes(column))
    : allColumns;
  const types = columns.map((column) => mysqlSqlType(stream.jsonSchema.properties?.[column] ?? {}));
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;
  const batchSize = Math.min(ctx.batchSize ?? config.batch_size, SET_BASED_MAX_ROWS);
  const chunks = chunk(records, batchSize);

  const incomingColumn = (column: string): string => quoteIdent(`incoming_${column}`);
  const typedColumns = `${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_meta")}`;
  const typedDefinitions = [
    ...columns.map((column, index) => ({ name: column, type: types[index]! })),
    { name: "_extracted_at", type: "datetime(6)" },
    { name: "_meta", type: "json" },
  ];
  const typedSelects = columns.map((column) => `jt.${quoteIdent(column)}`).join(", ");
  const typedInputSelects = [
    ...columns.map((column) => `jt.${quoteIdent(column)} as ${incomingColumn(column)}`),
    `jt.${quoteIdent("_extracted_at")} as ${incomingColumn("_extracted_at")}`,
    `jt.${quoteIdent("_meta")} as ${incomingColumn("_meta")}`,
  ].join(", ");
  const typedOutputSelects = [
    ...columns.map((column) => incomingColumn(column)),
    incomingColumn("_extracted_at"),
    incomingColumn("_meta"),
  ].join(", ");
  const typedSource = jsonTableSource(typedDefinitions);
  const conflict =
    dedupe && primaryKey.length > 0
      ? mysqlUpsertClause(columns, primaryKey, false, incomingColumn)
      : "";

  try {
    await client.beginTransaction();
    throwIfAborted(ctx.signal);
    for (const batch of chunks) {
      throwIfAborted(ctx.signal);
      const normal = batch.filter((record) => record.meta?.deleted !== true);
      const deleted = batch.filter((record) => record.meta?.deleted === true);

      if (config.write_raw) {
        const rawRows = batch.map((record) => ({
          _raw_id: randomUUID(),
          _extracted_at: mysqlDateTimeString(record.emittedAt),
          _data: record.data,
        }));
        const rawDefinitions = [
          { name: "_raw_id", type: "char(36)" },
          { name: "_extracted_at", type: "datetime(6)" },
          { name: "_data", type: "json" },
        ];
        await client.query(
          `insert into ${qualified(names.schema, names.raw)}
             (${quoteIdent("_raw_id")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_data")})
           select jt.${quoteIdent("_raw_id")}, jt.${quoteIdent("_extracted_at")}, jt.${quoteIdent("_data")}
           from ${jsonTableSource(rawDefinitions)}`,
          [JSON.stringify(rawRows)],
        );
      }

      if (normal.length > 0) {
        const typedRows = normal.map((record) => {
          const data = stream.selectedFields ? pickFields(record.data, stream.selectedFields) : record.data;
          const errors: Array<{ field: string; message: string }> = [];
          const row: Record<string, unknown> = {};
          for (let index = 0; index < columns.length; index++) {
            const column = columns[index]!;
            const coerced = coerceValue(stream.jsonSchema.properties?.[column] ?? {}, data[column]);
            if (coerced.error) errors.push({ field: column, message: coerced.error });
            row[column] = jsonColumnValue(types[index]!, coerced.value);
          }
          row._extracted_at = mysqlDateTimeString(record.emittedAt);
          row._meta = errors.length > 0 ? { errors } : {};
          return row;
        });
        const typedJson = JSON.stringify(typedRows);

        await client.query(
          `insert into ${qualified(names.schema, names.table)} (${typedColumns})
           select ${typedOutputSelects} from (
             select ${typedInputSelects}
             from ${typedSource}
           ) as incoming
           ${conflict}`,
          [typedJson],
        );

        if (writeHistory) {
          await client.query(
            `insert into ${qualified(names.schema, names.history)}
               (${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")})
             select ${typedSelects}, jt.${quoteIdent("_extracted_at")}
             from ${typedSource}`,
            [typedJson],
          );
        }
      }

      if (deleted.length > 0 && primaryKey.length > 0 && (stream.deleteMode ?? "soft") !== "ignore") {
        if ((stream.deleteMode ?? "soft") === "hard") {
          const pkRows = deleted.map((record) => {
            const row: Record<string, unknown> = {};
            for (const column of primaryKey) {
              row[column] = jsonColumnValue(mysqlSqlType(stream.jsonSchema.properties?.[column] ?? {}), record.data[column] ?? null);
            }
            return row;
          });
          const pkDefinitions = primaryKey.map((column) => ({
            name: column,
            type: mysqlSqlType(stream.jsonSchema.properties?.[column] ?? {}),
          }));
          const pkSelects = primaryKey.map((column) => `jt.${quoteIdent(column)}`).join(", ");
          await client.query(
            `delete from ${qualified(names.schema, names.table)}
             where (${primaryKey.map(quoteIdent).join(", ")}) in (
               select ${pkSelects} from ${jsonTableSource(pkDefinitions)}
             )`,
            [JSON.stringify(pkRows)],
          );
        } else {
          const tombstones = deleted.map((record) => {
            const row: Record<string, unknown> = {};
            for (let index = 0; index < columns.length; index++) {
              const column = columns[index]!;
              row[column] = primaryKey.includes(column)
                ? jsonColumnValue(types[index]!, record.data[column] ?? null)
                : null;
            }
            row._extracted_at = mysqlDateTimeString(record.emittedAt);
            row._meta = { deleted: true };
            return row;
          });
          const tombstoneConflict =
            dedupe && primaryKey.length > 0
              ? `on duplicate key update
                   ${quoteIdent("_deleted")} = true,
                   ${quoteIdent("_deleted_at")} = now(6),
                   ${quoteIdent("_extracted_at")} = greatest(${quoteIdent("_extracted_at")}, ${incomingColumn("_extracted_at")})`
              : "";
          await client.query(
            `insert into ${qualified(names.schema, names.table)}
               (${typedColumns}, ${quoteIdent("_deleted")}, ${quoteIdent("_deleted_at")})
             select ${typedOutputSelects}, true, now(6) from (
               select ${typedInputSelects}
               from ${typedSource}
             ) as incoming
             ${tombstoneConflict}`,
            [JSON.stringify(tombstones)],
          );
        }
      }
    }
    throwIfAborted(ctx.signal);
    await client.commit();
  } catch (error) {
    await client.rollback().catch(() => undefined);
    if (ctx.signal.aborted) throw new CancelledError();
    throw error;
  }
}

async function writeBatch(
  client: Connection,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  throwIfAborted(ctx.signal);
  if (records.length === 0) return;
  if (config.set_based_writes && jsonTableSupport.get(ctx) === true) {
    await writeBatchSetBased(client, config, stream, records, ctx);
    return;
  }
  await writeBatchLegacy(client, config, stream, records, ctx);
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseMysqlDestinationConfig(config);
  const client = await connectMysql(parsed as MysqlConnectionConfig);
  try {
    await client.query("select 1");
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } finally {
    await client.end();
  }
}

async function withDdlLock<T>(client: Connection, config: DestinationConfig, work: () => Promise<T>): Promise<T> {
  const lockName = `gasbyte-ddl:${targetDatabase(config)}`.slice(0, 64);
  const [rows] = await client.query<RowDataPacket[]>("select get_lock(?, 10) as locked", [lockName]);
  if (Number(rows[0]?.locked) !== 1) {
    throw new ConnectorError("destination", "could not acquire the destination schema lock");
  }
  try {
    return await work();
  } finally {
    await client.query("select release_lock(?)", [lockName]).catch(() => undefined);
  }
}

async function beginStream(
  config: JsonObject,
  stream: ConfiguredStream,
  ctx: ConnectorContext,
  options: { reset?: boolean } = {},
): Promise<void> {
  throwIfAborted(ctx.signal);
  const parsed = parseMysqlDestinationConfig(config);
  const client = await connectMysql(parsed as MysqlConnectionConfig);
  const detach = attachAbort(client, ctx.signal);
  try {
    throwIfAborted(ctx.signal);
    const [versionRows] = await client.query<RowDataPacket[]>("select version() as version");
    throwIfAborted(ctx.signal);
    let jsonTable = supportsJsonTable(String(versionRows[0]?.version ?? ""));
    if (jsonTable) {
      try {
        await client.query(
          `select * from json_table('[{"a":1,"j":{"x":1}}]', '$[*]' columns (
             a int path '$.a',
             j json path '$.j'
           )) as jt limit 1`,
        );
      } catch {
        jsonTable = false;
      }
    }
    throwIfAborted(ctx.signal);
    jsonTableSupport.set(ctx, jsonTable);
    await withDdlLock(client, parsed, async () => {
      throwIfAborted(ctx.signal);
      await ensureTables(client, parsed, stream);
      throwIfAborted(ctx.signal);
      if (
        (stream.syncMode.write === "overwrite" || stream.syncMode.write === "overwrite_deduped") &&
        options.reset !== false
      ) {
        const names = tableNames(parsed, stream);
        await client.query(`truncate table ${qualified(names.schema, names.table)}`);
        if (parsed.write_raw) await client.query(`truncate table ${qualified(names.schema, names.raw)}`);
        await client.query(`truncate table ${qualified(names.schema, names.history)}`);
      }
      throwIfAborted(ctx.signal);
    });
  } catch (error) {
    if (ctx.signal.aborted) throw new CancelledError();
    throw error;
  } finally {
    detach();
    await client.end().catch(() => undefined);
  }
}

interface StreamClient {
  client: Connection;
  detach: () => void;
}

/** One connection per stream for the lifetime of a stream's sync. */
const clients = new WeakMap<ConnectorContext, Map<string, StreamClient>>();

async function clientFor(config: DestinationConfig, stream: ConfiguredStream, ctx: ConnectorContext): Promise<Connection> {
  throwIfAborted(ctx.signal);
  let byStream = clients.get(ctx);
  if (!byStream) {
    byStream = new Map();
    clients.set(ctx, byStream);
  }
  const key = `${stream.namespace}.${stream.name}`;
  const existing = byStream.get(key);
  if (existing) {
    throwIfAborted(ctx.signal);
    return existing.client;
  }
  const client = await connectMysql(config as MysqlConnectionConfig);
  if (ctx.signal.aborted) {
    client.destroy();
    throw new CancelledError();
  }
  const detach = attachAbort(client, ctx.signal);
  byStream.set(key, { client, detach });
  return client;
}

const write = async (
  config: JsonObject,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> => {
  throwIfAborted(ctx.signal);
  const parsed = parseMysqlDestinationConfig(config);
  const client = await clientFor(parsed, stream, ctx);
  await writeBatch(client, parsed, stream, records, ctx);
};

const finishStream = async (_config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> => {
  const byStream = clients.get(ctx);
  const key = `${stream.namespace}.${stream.name}`;
  const entry = byStream?.get(key);
  if (!entry) return;
  byStream!.delete(key);
  entry.detach();
  await entry.client.end().catch(() => undefined);
};

const clearStream = async (
  config: JsonObject,
  stream: ConfiguredStream,
  ctx?: ConnectorContext,
): Promise<void> => {
  throwIfAborted(ctx?.signal);
  const parsed = parseMysqlDestinationConfig(config);
  const client = await connectMysql(parsed as MysqlConnectionConfig);
  const detach = attachAbort(client, ctx?.signal);
  try {
    throwIfAborted(ctx?.signal);
    await withDdlLock(client, parsed, async () => {
      throwIfAborted(ctx?.signal);
      await ensureTables(client, parsed, stream);
      throwIfAborted(ctx?.signal);
      const names = tableNames(parsed, stream);
      await client.query(`truncate table ${qualified(names.schema, names.table)}`);
      if (parsed.write_raw) await client.query(`truncate table ${qualified(names.schema, names.raw)}`);
      await client.query(`truncate table ${qualified(names.schema, names.history)}`);
      throwIfAborted(ctx?.signal);
    });
  } catch (error) {
    if (ctx?.signal.aborted) throw new CancelledError();
    throw error;
  } finally {
    detach();
    await client.end().catch(() => undefined);
  }
};

export { jsonTableSource as mysqlJsonTableSource, supportsJsonTable };

export const destinationMysql: DestinationConnector = {
  spec,
  check,
  connectionBudget: mysqlConnectionBudget,
  beginStream,
  writeBatch: write,
  finishStream,
  clearStream,
  resolveTarget,
};
