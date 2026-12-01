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
import { ConnectorError } from "../core/errors.ts";
import { pickFields } from "../core/json.ts";
import { jsonSchemaToSqlType, safeTableName } from "../core/catalog.ts";
import { connectPg, parsePgConnection, pgConnectionSchema, qualified, quoteIdent } from "./postgres/common.ts";

const destinationConfigSchema = pgConnectionSchema.and(
  z.object({
    schema: z.string().min(1).default("public"),
    prefix: z.string().default(""),
    batch_size: z.number().int().min(1).max(10000).default(1000),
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
      schema: { type: "string", default: "public" },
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

function parseConfig(config: JsonObject): DestinationConfig {
  return destinationConfigSchema.parse(config);
}

function tableNames(
  config: DestinationConfig,
  stream: ConfiguredStream,
): { schema: string; table: string; raw: string; history: string } {
  const base = safeTableName(`${config.prefix}${stream.name}`);
  return { schema: config.schema, table: base, raw: `_raw_${base}`, history: `${base}__history` };
}

/** Resolve the typed destination table for a stream without connecting. */
export function destinationTableName(config: JsonObject, stream: string): { schema: string; table: string } {
  const parsed = parseConfig(config);
  return { schema: parsed.schema, table: safeTableName(`${parsed.prefix}${stream}`) };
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

  await client.query(
    `create table if not exists ${qualified(names.schema, names.raw)} (
       ${quoteIdent("_raw_id")} uuid primary key default gen_random_uuid(),
       ${quoteIdent("_extracted_at")} timestamptz not null,
       ${quoteIdent("_data")} jsonb not null
     )`,
  );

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

async function writeBatch(
  client: pg.Client,
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  const names = tableNames(config, stream);
  const columns = columnsOf(stream);
  const primaryKey = stream.primaryKey[0] ?? [];
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const writeHistory = dedupe;

  const rowsPerStatement = Math.max(1, Math.floor(MAX_PARAMS / (columns.length + 3)));
  const chunks = chunk(records, Math.min(rowsPerStatement, ctx.batchSize || config.batch_size, 1000));

  await client.query("BEGIN");
  try {
    for (const batch of chunks) {
      const normal = batch.filter((record) => record.meta?.deleted !== true);
      const deleted = batch.filter((record) => record.meta?.deleted === true);
      const extractedAt = normal.map((record) => record.emittedAt);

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
          await client.query(
            `insert into ${qualified(names.schema, names.table)}
               (${columns.map(quoteIdent).join(", ")}, ${quoteIdent("_extracted_at")},
                ${quoteIdent("_deleted")}, ${quoteIdent("_deleted_at")})
             values (${placeholders}, $${columns.length + 1}::timestamptz, true, now())
             on conflict (${primaryKey.map(quoteIdent).join(", ")}) do update set
               ${quoteIdent("_deleted")} = true,
               ${quoteIdent("_deleted_at")} = now(),
               ${quoteIdent("_extracted_at")} = excluded.${quoteIdent("_extracted_at")}`,
            [...values, record.emittedAt],
          );
        }
      }
    }
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  }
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

const beginStream = async (config: JsonObject, stream: ConfiguredStream): Promise<void> => {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    await client.query("BEGIN");
    // Parallel streams share a destination schema; serialize DDL to avoid CREATE SCHEMA races.
    await client.query("select pg_advisory_xact_lock(hashtext($1))", [`gasbyte-ddl:${parsed.schema}`]);
    await ensureTables(client, parsed, stream);
    if (stream.syncMode.write === "overwrite" || stream.syncMode.write === "overwrite_deduped") {
      const names = tableNames(parsed, stream);
      await client.query(
        `truncate table ${qualified(names.schema, names.table)},
                         ${qualified(names.schema, names.raw)},
                         ${qualified(names.schema, names.history)}`,
      );
    }
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    await client.end();
  }
};

/** One connection per stream for the lifetime of a stream's sync. */
const clients = new WeakMap<ConnectorContext, Map<string, pg.Client>>();

async function clientFor(config: DestinationConfig, stream: ConfiguredStream, ctx: ConnectorContext): Promise<pg.Client> {
  let byStream = clients.get(ctx);
  if (!byStream) {
    byStream = new Map();
    clients.set(ctx, byStream);
  }
  const key = `${stream.namespace}.${stream.name}`;
  const existing = byStream.get(key);
  if (existing) return existing;
  const client = await connectPg(config);
  byStream.set(key, client);
  return client;
}

const write = async (
  config: JsonObject,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> => {
  const parsed = parseConfig(config);
  const client = await clientFor(parsed, stream, ctx);
  await writeBatch(client, parsed, stream, records, ctx);
};

const finishStream = async (config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> => {
  const byStream = clients.get(ctx);
  const key = `${stream.namespace}.${stream.name}`;
  const client = byStream?.get(key);
  if (!client) return;
  byStream!.delete(key);
  await client.end();
};

const clearStream = async (config: JsonObject, stream: ConfiguredStream): Promise<void> => {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    await client.query("BEGIN");
    await client.query("select pg_advisory_xact_lock(hashtext($1))", [`gasbyte-ddl:${parsed.schema}`]);
    await ensureTables(client, parsed, stream);
    const names = tableNames(parsed, stream);
    await client.query(
      `truncate table ${qualified(names.schema, names.table)},
                       ${qualified(names.schema, names.raw)},
                       ${qualified(names.schema, names.history)}`,
    );
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    await client.end();
  }
};

export const destinationPostgres: DestinationConnector = {
  spec,
  check,
  beginStream,
  writeBatch: write,
  finishStream,
  clearStream,
};
