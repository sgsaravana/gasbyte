import type pg from "pg";
import { z } from "zod";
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
import { jsonSchemaToSqlType, safeTableName } from "../core/catalog.ts";
import {
  bindPgAbort,
  connectPg,
  isPgClientBroken,
  parsePgConnection,
  pgConnectionSchema,
  qualified,
  quoteIdent,
} from "./postgres/common.ts";

const destinationConfigSchema = pgConnectionSchema.and(
  z.object({
    schema: z.string().min(1).default("public"),
    prefix: z.string().default(""),
    batch_size: z.number().int().min(1).max(10000).default(1000),
    write_raw: z.boolean().default(true),
    set_based_writes: z.boolean().default(true),
  }),
);

type DestinationConfig = z.infer<typeof destinationConfigSchema>;

const MAX_PARAMS = 60_000;

const spec: ConnectorSpec = {
  name: "destination-postgres",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Postgres database destination",
  supportLevel: "certified",
  connectionSpecification: {
    type: "object",
    properties: {
      url: { type: "string" },
      host: { type: "string" },
      port: { type: "integer", default: 5432 },
      database: { type: "string" },
      user: { type: "string" },
      password: { type: "string", format: "password" },
      ssl: { type: "boolean", default: false },
      ssl_ca: {
        type: "string",
        format: "multiline",
        title: "SSL CA certificate",
        description:
          "PEM-encoded CA certificate used to verify the database server certificate. Setting it enables SSL verification with that CA.",
      },
      schema: { type: "string", default: "public" },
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
        description: "Use JSON record sets instead of parameterized multi-row inserts",
      },
    },
    required: [],
  },
  capabilities: {
    writeModes: ["append", "overwrite", "append_deduped", "overwrite_deduped"],
    transport: ["stdio"],
  },
};

function parseConfig(config: JsonObject): DestinationConfig {
  return destinationConfigSchema.parse(config);
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) throw new CancelledError();
}

type StreamSelector = string | { namespace?: string; stream: string };

function tableNames(
  config: DestinationConfig,
  stream: ConfiguredStream,
): { schema: string; table: string; raw: string; history: string } {
  const base = safeTableName(`${config.prefix}${stream.name}`);
  return { schema: config.schema, table: base, raw: `_raw_${base}`, history: `${base}__history` };
}

/** Resolve the typed destination table for a stream without connecting. */
export function destinationTableName(
  config: JsonObject,
  stream: StreamSelector,
): { schema: string; table: string } {
  const parsed = parseConfig(config);
  const name = typeof stream === "string" ? stream : stream.stream;
  return { schema: parsed.schema, table: safeTableName(`${parsed.prefix}${name}`) };
}

/** Stable identity of the destination table a stream writes to. */
export function resolveTarget(config: JsonObject, stream: ConfiguredStream): string {
  const names = tableNames(parseConfig(config), stream);
  return `${names.schema}.${names.table}`;
}

function columnsOf(stream: ConfiguredStream): string[] {
  const all = Object.keys(stream.jsonSchema.properties ?? {});
  if (!stream.selectedFields) return all;
  return all.filter((column) => stream.selectedFields!.includes(column));
}

function columnType(stream: ConfiguredStream, column: string): string {
  return jsonSchemaToSqlType(stream.jsonSchema.properties?.[column] ?? {});
}

async function ensureTables(client: pg.Client, config: DestinationConfig, stream: ConfiguredStream): Promise<void> {
  const names = tableNames(config, stream);
  const columns = columnsOf(stream);
  if (columns.length === 0) throw new ConnectorError("schema", `stream ${stream.name} has no selected columns`);

  await client.query(`create schema if not exists ${quoteIdent(names.schema)}`);

  const typedDefinitions = columns.map((column) => `${quoteIdent(column)} ${columnType(stream, column)}`).join(", ");
  await client.query(
    `create table if not exists ${qualified(names.schema, names.table)} (
       ${typedDefinitions},
       ${quoteIdent("_extracted_at")} timestamptz not null,
       ${quoteIdent("_meta")} jsonb not null default '{}'::jsonb,
       ${quoteIdent("_deleted")} boolean not null default false,
       ${quoteIdent("_deleted_at")} timestamptz
     )`,
  );

  // Additive schema evolution only; never drop or narrow a column automatically.
  for (const column of columns) {
    await client.query(
      `alter table ${qualified(names.schema, names.table)}
         add column if not exists ${quoteIdent(column)} ${columnType(stream, column)}`,
    );
  }
  await client.query(
    `alter table ${qualified(names.schema, names.table)}
       add column if not exists ${quoteIdent("_deleted")} boolean not null default false`,
  );
  await client.query(
    `alter table ${qualified(names.schema, names.table)}
       add column if not exists ${quoteIdent("_deleted_at")} timestamptz`,
  );

  if (config.write_raw) {
    await client.query(
      `create table if not exists ${qualified(names.schema, names.raw)} (
         ${quoteIdent("_raw_id")} uuid primary key default gen_random_uuid(),
         ${quoteIdent("_extracted_at")} timestamptz not null,
         ${quoteIdent("_data")} jsonb not null
       )`,
    );
  }

  await client.query(
    `create table if not exists ${qualified(names.schema, names.history)} (
       ${typedDefinitions},
       ${quoteIdent("_extracted_at")} timestamptz not null
     )`,
  );

  for (const column of columns) {
    await client.query(
      `alter table ${qualified(names.schema, names.history)}
         add column if not exists ${quoteIdent(column)} ${columnType(stream, column)}`,
    );
  }

  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const indexName = safeTableName(`pk_${names.table}`);
  if (dedupe && primaryKey.length > 0) {
    // Only deduped modes need a unique key. Append must accept repeated PKs across runs.
    await client.query(
      `create unique index if not exists ${quoteIdent(indexName)}
         on ${qualified(names.schema, names.table)} (${primaryKey.map(quoteIdent).join(", ")})`,
    );
  } else {
    await client.query(`drop index if exists ${qualified(names.schema, indexName)}`);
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
      return { value: Number(value) };
    }
    return { value: null, error: "expected a number" };
  }
  if (types.includes("boolean")) {
    if (typeof value === "boolean") return { value };
    if (value === "true" || value === "false") return { value: value === "true" };
    return { value: null, error: "expected a boolean" };
  }
  if (types.includes("string") || types.length === 0) {
    if (typeof value === "string") return { value };
    if (typeof value === "number" || typeof value === "boolean") return { value: String(value) };
    return { value: null, error: "expected a string" };
  }
  return { value: JSON.stringify(value) };
}

function chunk<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let index = 0; index < items.length; index += size) chunks.push(items.slice(index, index + size));
  return chunks;
}

async function writeBatchLegacy(
  client: pg.Client,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  throwIfAborted(ctx.signal);
  const names = tableNames(config, stream);
  const columns = columnsOf(stream);
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;

  const rowsPerStatement = Math.max(1, Math.floor(MAX_PARAMS / (columns.length + 3)));
  const chunks = chunk(records, Math.min(rowsPerStatement, ctx.batchSize ?? config.batch_size));

  try {
    await client.query("BEGIN");
    throwIfAborted(ctx.signal);
    for (const batch of chunks) {
      throwIfAborted(ctx.signal);
      const normal = batch.filter((record) => record.meta?.deleted !== true);
      const deleted = batch.filter((record) => record.meta?.deleted === true);
      const extractedAt = normal.map((record) => record.emittedAt);

      if (config.write_raw) {
        const rawParams: unknown[] = [];
        const rawTuples: string[] = [];
        for (const record of batch) {
          rawTuples.push(`($${rawParams.length + 1}::timestamptz, $${rawParams.length + 2}::jsonb)`);
          rawParams.push(record.emittedAt, JSON.stringify(record.data));
        }
        await client.query(
          `insert into ${qualified(names.schema, names.raw)} (${quoteIdent("_extracted_at")}, ${quoteIdent("_data")})
           values ${rawTuples.join(", ")}`,
          rawParams,
        );
      }

      const typedParams: unknown[] = [];
      const historyParams: unknown[] = [];
      const typedTuples: string[] = [];
      const historyTuples: string[] = [];
      for (let index = 0; index < normal.length; index++) {
        const record = normal[index]!;
        const data = stream.selectedFields ? pickFields(record.data, stream.selectedFields) : record.data;
        const errors: Array<{ field: string; message: string }> = [];
        const values: unknown[] = [];
        for (const column of columns) {
          const coerced = coerceValue(stream.jsonSchema.properties?.[column] ?? {}, data[column]);
          if (coerced.error) errors.push({ field: column, message: coerced.error });
          values.push(coerced.value);
        }

        const typedStart = typedParams.length;
        typedParams.push(...values, extractedAt[index]!, errors.length > 0 ? JSON.stringify({ errors }) : "{}");
        const typedPlaceholders = columns.map((_, offset) => `$${typedStart + offset + 1}`).join(", ");
        typedTuples.push(
          `(${typedPlaceholders}, $${typedStart + columns.length + 1}::timestamptz, $${typedStart + columns.length + 2}::jsonb)`,
        );

        const historyStart = historyParams.length;
        historyParams.push(...values, extractedAt[index]!);
        const historyPlaceholders = columns.map((_, offset) => `$${historyStart + offset + 1}`).join(", ");
        historyTuples.push(`(${historyPlaceholders}, $${historyStart + columns.length + 1}::timestamptz)`);
      }

      const typedColumns = `${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_meta")}`;
      let conflict = "";
      if (dedupe && primaryKey.length > 0) {
        const updates = columns
          .filter((column) => !primaryKey.includes(column))
          .map((column) => `${quoteIdent(column)} = excluded.${quoteIdent(column)}`);
        updates.push(`${quoteIdent("_extracted_at")} = excluded.${quoteIdent("_extracted_at")}`);
        updates.push(`${quoteIdent("_meta")} = excluded.${quoteIdent("_meta")}`);
        updates.push(`${quoteIdent("_deleted")} = false`);
        updates.push(`${quoteIdent("_deleted_at")} = null`);
        conflict = `on conflict (${primaryKey.map(quoteIdent).join(", ")}) do update set ${updates.join(", ")}
                    where excluded.${quoteIdent("_extracted_at")} >= ${quoteIdent(names.table)}.${quoteIdent("_extracted_at")}`;
      }

      if (normal.length > 0) {
        await client.query(
          `insert into ${qualified(names.schema, names.table)} (${typedColumns})
           values ${typedTuples.join(", ")} ${conflict}`,
          typedParams,
        );

        if (writeHistory) {
          await client.query(
            `insert into ${qualified(names.schema, names.history)}
               (${typedColumns.replace(`, ${quoteIdent("_meta")}`, "")})
             values ${historyTuples.join(", ")}`,
            historyParams,
          );
        }
      }

      if (deleted.length > 0 && primaryKey.length > 0 && (stream.deleteMode ?? "soft") !== "ignore") {
        for (const record of deleted) {
          const pkValues = primaryKey.map((column) => record.data[column] ?? null);
          if ((stream.deleteMode ?? "soft") === "hard") {
            const where = primaryKey
              .map((column, index) => `${quoteIdent(column)} = $${index + 1}`)
              .join(" and ");
            await client.query(`delete from ${qualified(names.schema, names.table)} where ${where}`, pkValues);
            continue;
          }
          const values = columns.map((column) =>
            primaryKey.includes(column) ? (record.data[column] ?? null) : null,
          );
          const placeholders = columns.map((_, index) => `$${index + 1}`).join(", ");
          const tombstoneConflict =
            dedupe && primaryKey.length > 0
              ? `on conflict (${primaryKey.map(quoteIdent).join(", ")}) do update set
                   ${quoteIdent("_deleted")} = true,
                   ${quoteIdent("_deleted_at")} = now(),
                   ${quoteIdent("_extracted_at")} = excluded.${quoteIdent("_extracted_at")}`
              : "";
          await client.query(
            `insert into ${qualified(names.schema, names.table)}
               (${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")},
                ${quoteIdent("_deleted")}, ${quoteIdent("_deleted_at")})
             values (${placeholders}, $${columns.length + 1}::timestamptz, true, now()) ${tombstoneConflict}`,
            [...values, record.emittedAt],
          );
        }
      }
    }
    throwIfAborted(ctx.signal);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    if (ctx.signal.aborted) throw new CancelledError();
    throw error;
  }
}

const SET_BASED_MAX_ROWS = 10_000;

function jsonColumnValue(type: string, value: unknown): unknown {
  if (type === "jsonb" && typeof value === "string") {
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }
  return value;
}

async function writeBatchSetBased(
  client: pg.Client,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  throwIfAborted(ctx.signal);
  const names = tableNames(config, stream);
  const columns = columnsOf(stream);
  const types = columns.map((column) => columnType(stream, column));
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;
  const batchSize = Math.min(ctx.batchSize ?? config.batch_size, SET_BASED_MAX_ROWS);
  const chunks = chunk(records, batchSize);

  const typedColumns = `${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")}, ${quoteIdent("_meta")}`;
  const typedDefinitions = [
    ...columns.map((column, index) => `${quoteIdent(column)} ${types[index]}`),
    `${quoteIdent("_extracted_at")} timestamptz`,
    `${quoteIdent("_meta")} jsonb`,
  ].join(", ");
  const typedSelects = columns.map((column) => `x.${quoteIdent(column)}`).join(", ");

  let conflict = "";
  if (dedupe && primaryKey.length > 0) {
    const updates = columns
      .filter((column) => !primaryKey.includes(column))
      .map((column) => `${quoteIdent(column)} = excluded.${quoteIdent(column)}`);
    updates.push(`${quoteIdent("_extracted_at")} = excluded.${quoteIdent("_extracted_at")}`);
    updates.push(`${quoteIdent("_meta")} = excluded.${quoteIdent("_meta")}`);
    updates.push(`${quoteIdent("_deleted")} = false`);
    updates.push(`${quoteIdent("_deleted_at")} = null`);
    conflict = `on conflict (${primaryKey.map(quoteIdent).join(", ")}) do update set ${updates.join(", ")}
                where excluded.${quoteIdent("_extracted_at")} >= ${quoteIdent(names.table)}.${quoteIdent("_extracted_at")}`;
  }

  try {
    await client.query("BEGIN");
    throwIfAborted(ctx.signal);
    for (const batch of chunks) {
      throwIfAborted(ctx.signal);
      const normal = batch.filter((record) => record.meta?.deleted !== true);
      const deleted = batch.filter((record) => record.meta?.deleted === true);

      if (config.write_raw) {
        const rawRows = batch.map((record) => ({
          _extracted_at: record.emittedAt,
          _data: record.data,
        }));
        await client.query(
          `insert into ${qualified(names.schema, names.raw)}
             (${quoteIdent("_extracted_at")}, ${quoteIdent("_data")})
           select x.${quoteIdent("_extracted_at")}, x.${quoteIdent("_data")}
           from jsonb_to_recordset($1::jsonb) as x(
             ${quoteIdent("_extracted_at")} timestamptz,
             ${quoteIdent("_data")} jsonb
           )`,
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
          row._extracted_at = record.emittedAt;
          row._meta = errors.length > 0 ? { errors } : {};
          return row;
        });
        const typedJson = JSON.stringify(typedRows);

        await client.query(
          `insert into ${qualified(names.schema, names.table)} (${typedColumns})
           select ${typedSelects}, x.${quoteIdent("_extracted_at")}, x.${quoteIdent("_meta")}
           from jsonb_to_recordset($1::jsonb) as x(${typedDefinitions})
           ${conflict}`,
          [typedJson],
        );

        if (writeHistory) {
          await client.query(
            `insert into ${qualified(names.schema, names.history)}
               (${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")})
             select ${typedSelects}, x.${quoteIdent("_extracted_at")}
             from jsonb_to_recordset($1::jsonb) as x(${typedDefinitions})`,
            [typedJson],
          );
        }
      }

      if (deleted.length > 0 && primaryKey.length > 0 && (stream.deleteMode ?? "soft") !== "ignore") {
        if ((stream.deleteMode ?? "soft") === "hard") {
          const pkRows = deleted.map((record) => {
            const row: Record<string, unknown> = {};
            for (const column of primaryKey) {
              row[column] = jsonColumnValue(columnType(stream, column), record.data[column] ?? null);
            }
            return row;
          });
          const pkDefinitions = primaryKey
            .map((column) => `${quoteIdent(column)} ${columnType(stream, column)}`)
            .join(", ");
          const pkSelects = primaryKey.map((column) => `x.${quoteIdent(column)}`).join(", ");
          await client.query(
            `delete from ${qualified(names.schema, names.table)}
             where (${primaryKey.map(quoteIdent).join(", ")}) in (
               select ${pkSelects}
               from jsonb_to_recordset($1::jsonb) as x(${pkDefinitions})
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
            row._extracted_at = record.emittedAt;
            row._meta = { deleted: true };
            return row;
          });
          const tombstoneConflict =
            dedupe && primaryKey.length > 0
              ? `on conflict (${primaryKey.map(quoteIdent).join(", ")}) do update set
                   ${quoteIdent("_deleted")} = true,
                   ${quoteIdent("_deleted_at")} = now(),
                   ${quoteIdent("_extracted_at")} = excluded.${quoteIdent("_extracted_at")}`
              : "";
          await client.query(
            `insert into ${qualified(names.schema, names.table)}
               (${typedColumns}, ${quoteIdent("_deleted")}, ${quoteIdent("_deleted_at")})
             select ${typedSelects}, x.${quoteIdent("_extracted_at")}, x.${quoteIdent("_meta")}, true, now()
             from jsonb_to_recordset($1::jsonb) as x(${typedDefinitions})
             ${tombstoneConflict}`,
            [JSON.stringify(tombstones)],
          );
        }
      }
    }
    throwIfAborted(ctx.signal);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    if (ctx.signal.aborted) throw new CancelledError();
    throw error;
  }
}

async function writeBatch(
  client: pg.Client,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  throwIfAborted(ctx.signal);
  if (records.length === 0) return;
  if (config.set_based_writes) {
    await writeBatchSetBased(client, config, stream, records, ctx);
    return;
  }
  await writeBatchLegacy(client, config, stream, records, ctx);
}

const check = async (config: JsonObject): Promise<CheckResult> => {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    await client.query("select 1");
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } finally {
    await client.end();
  }
};

const beginStream = async (
  config: JsonObject,
  stream: ConfiguredStream,
  ctx?: ConnectorContext,
  options: { reset?: boolean } = {},
): Promise<void> => {
  throwIfAborted(ctx?.signal);
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  const detach = bindPgAbort(client, ctx?.signal);
  try {
    throwIfAborted(ctx?.signal);
    await client.query("BEGIN");
    throwIfAborted(ctx?.signal);
    // Parallel streams share a destination schema; serialize DDL to avoid CREATE SCHEMA races.
    await client.query("select pg_advisory_xact_lock(hashtext($1))", [`gasbyte-ddl:${parsed.schema}`]);
    throwIfAborted(ctx?.signal);
    await ensureTables(client, parsed, stream);
    throwIfAborted(ctx?.signal);
    if (
      (stream.syncMode.write === "overwrite" || stream.syncMode.write === "overwrite_deduped") &&
      options.reset !== false
    ) {
      const names = tableNames(parsed, stream);
      const tables = [names.table, names.history];
      if (parsed.write_raw) tables.push(names.raw);
      await client.query(
        `truncate table ${tables.map((table) => qualified(names.schema, table)).join(", ")}`,
      );
    }
    throwIfAborted(ctx?.signal);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    if (ctx?.signal.aborted) throw new CancelledError();
    throw error;
  } finally {
    detach();
    await client.end().catch(() => undefined);
  }
};

interface StreamClient {
  client: pg.Client;
  detach: () => void;
}

/** One connection per stream for the lifetime of a stream's sync. */
const clients = new WeakMap<ConnectorContext, Map<string, StreamClient>>();

async function clientFor(config: DestinationConfig, stream: ConfiguredStream, ctx: ConnectorContext): Promise<pg.Client> {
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
    if (!isPgClientBroken(existing.client)) return existing.client;
    // The connection dropped between batches; the previous transaction committed,
    // so replace the dead client before opening the next one.
    byStream.delete(key);
    existing.detach();
    await existing.client.end().catch(() => undefined);
  }
  const client = await connectPg(config);
  if (ctx.signal.aborted) {
    await client.end().catch(() => undefined);
    throw new CancelledError();
  }
  const detach = bindPgAbort(client, ctx.signal);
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
  const parsed = parseConfig(config);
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
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  const detach = bindPgAbort(client, ctx?.signal);
  try {
    throwIfAborted(ctx?.signal);
    await client.query("BEGIN");
    throwIfAborted(ctx?.signal);
    await client.query("select pg_advisory_xact_lock(hashtext($1))", [`gasbyte-ddl:${parsed.schema}`]);
    throwIfAborted(ctx?.signal);
    await ensureTables(client, parsed, stream);
    throwIfAborted(ctx?.signal);
    const names = tableNames(parsed, stream);
    const tables = [names.table, names.history];
    if (parsed.write_raw) tables.push(names.raw);
    await client.query(
      `truncate table ${tables.map((table) => qualified(names.schema, table)).join(", ")}`,
    );
    throwIfAborted(ctx?.signal);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    if (ctx?.signal.aborted) throw new CancelledError();
    throw error;
  } finally {
    detach();
    await client.end().catch(() => undefined);
  }
};

export const destinationPostgres: DestinationConnector = {
  spec,
  check,
  beginStream,
  writeBatch: write,
  finishStream,
  clearStream,
  resolveTarget,
};
