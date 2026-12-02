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
import { ConnectorError } from "../core/errors.ts";
import { pickFields } from "../core/json.ts";
import { safeTableName } from "../core/catalog.ts";
import {
  connectMysql,
  databaseName,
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
      user: { type: "string" },
      password: { type: "string", format: "password" },
      ssl: { type: "boolean", default: false },
      schema: { type: "string", description: "Destination database; defaults to the connection database" },
      prefix: { type: "string", default: "" },
      batch_size: { type: "integer", default: 1000 },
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

/** Resolve the typed destination table for a stream without connecting. */
export function destinationTableName(config: JsonObject, stream: string): { schema: string; table: string } {
  const parsed = parseMysqlDestinationConfig(config);
  return { schema: targetDatabase(parsed), table: safeTableName(`${parsed.prefix}${stream}`) };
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

export function mysqlUpsertClause(columns: string[], primaryKey: string[], deleted: boolean): string {
  const guard = `values(${quoteIdent("_extracted_at")}) >= ${quoteIdent("_extracted_at")}`;
  const assignments = columns
    .filter((column) => !primaryKey.includes(column))
    .map((column) => `${quoteIdent(column)} = if(${guard}, values(${quoteIdent(column)}), ${quoteIdent(column)})`);
  assignments.push(`${quoteIdent("_meta")} = if(${guard}, values(${quoteIdent("_meta")}), ${quoteIdent("_meta")})`);
  assignments.push(`${quoteIdent("_deleted")} = if(${guard}, ${deleted ? "true" : "false"}, ${quoteIdent("_deleted")})`);
  assignments.push(
    `${quoteIdent("_deleted_at")} = if(${guard}, ${deleted ? `values(${quoteIdent("_deleted_at")})` : "null"}, ${quoteIdent("_deleted_at")})`,
  );
  // Assigned last so the guard compares against the previously stored timestamp.
  assignments.push(
    `${quoteIdent("_extracted_at")} = greatest(${quoteIdent("_extracted_at")}, values(${quoteIdent("_extracted_at")}))`,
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

  await client.query(
    `create table if not exists ${qualified(names.schema, names.raw)} (
       ${quoteIdent("_raw_id")} char(36) not null primary key,
       ${quoteIdent("_extracted_at")} datetime(6) not null,
       ${quoteIdent("_data")} json not null
     ) engine=InnoDB default charset=utf8mb4`,
  );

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

async function writeBatch(
  client: Connection,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  const names = tableNames(config, stream);
  const allColumns = Object.keys(stream.jsonSchema.properties ?? {});
  const columns = stream.selectedFields
    ? allColumns.filter((column) => stream.selectedFields!.includes(column))
    : allColumns;
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;

  const rowsPerStatement = Math.max(1, Math.floor(MAX_PARAMS / (columns.length + 3)));
  const batches = chunk(records, Math.min(rowsPerStatement, ctx.batchSize || config.batch_size, 1000));

  await client.beginTransaction();
  try {
    for (const batch of batches) {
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
    await client.commit();
  } catch (error) {
    await client.rollback().catch(() => undefined);
    throw error;
  }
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

async function beginStream(config: JsonObject, stream: ConfiguredStream): Promise<void> {
  const parsed = parseMysqlDestinationConfig(config);
  const client = await connectMysql(parsed as MysqlConnectionConfig);
  try {
    await withDdlLock(client, parsed, async () => {
      await ensureTables(client, parsed, stream);
      if (stream.syncMode.write === "overwrite" || stream.syncMode.write === "overwrite_deduped") {
        const names = tableNames(parsed, stream);
        await client.query(`truncate table ${qualified(names.schema, names.table)}`);
        await client.query(`truncate table ${qualified(names.schema, names.raw)}`);
        await client.query(`truncate table ${qualified(names.schema, names.history)}`);
      }
    });
  } finally {
    await client.end();
  }
}

/** One connection per stream for the lifetime of a stream's sync. */
const clients = new WeakMap<ConnectorContext, Map<string, Connection>>();

async function clientFor(config: DestinationConfig, stream: ConfiguredStream, ctx: ConnectorContext): Promise<Connection> {
  let byStream = clients.get(ctx);
  if (!byStream) {
    byStream = new Map();
    clients.set(ctx, byStream);
  }
  const key = `${stream.namespace}.${stream.name}`;
  const existing = byStream.get(key);
  if (existing) return existing;
  const client = await connectMysql(config as MysqlConnectionConfig);
  byStream.set(key, client);
  return client;
}

const write = async (
  config: JsonObject,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> => {
  const parsed = parseMysqlDestinationConfig(config);
  const client = await clientFor(parsed, stream, ctx);
  await writeBatch(client, parsed, stream, records, ctx);
};

const finishStream = async (_config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> => {
  const byStream = clients.get(ctx);
  const key = `${stream.namespace}.${stream.name}`;
  const client = byStream?.get(key);
  if (!client) return;
  byStream!.delete(key);
  await client.end();
};

const clearStream = async (config: JsonObject, stream: ConfiguredStream): Promise<void> => {
  const parsed = parseMysqlDestinationConfig(config);
  const client = await connectMysql(parsed as MysqlConnectionConfig);
  try {
    await withDdlLock(client, parsed, async () => {
      await ensureTables(client, parsed, stream);
      const names = tableNames(parsed, stream);
      await client.query(`truncate table ${qualified(names.schema, names.table)}`);
      await client.query(`truncate table ${qualified(names.schema, names.raw)}`);
      await client.query(`truncate table ${qualified(names.schema, names.history)}`);
    });
  } finally {
    await client.end();
  }
};

export const destinationMysql: DestinationConnector = {
  spec,
  check,
  beginStream,
  writeBatch: write,
  finishStream,
  clearStream,
};
