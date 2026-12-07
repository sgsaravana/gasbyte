import { randomUUID } from "node:crypto";
import { BigQuery, type Dataset, type Table, type TableField } from "@google-cloud/bigquery";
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
import { ConnectorError, publicError } from "../core/errors.ts";
import {
  bigQueryClientOptions,
  bigQueryConfigSchema,
  bigQueryTableId,
  deleteKeysSql,
  destinationTableName,
  fieldsForTable,
  insertJsonSql,
  insertRowBatches,
  jsonRowBatches,
  keyJson,
  mergeJsonSql,
  mergeSqlBatches,
  qualifiedBigQueryTable,
  type BigQueryConfig,
  type BigQueryField,
} from "./bigquery/common.ts";

const destinationConfigSchema = bigQueryConfigSchema.and(
  z.object({
    write_raw: z.boolean().default(true),
    set_based_writes: z.boolean().default(true),
  }),
);

type DestinationConfig = z.infer<typeof destinationConfigSchema>;

const spec: ConnectorSpec = {
  name: "destination-bigquery",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Google BigQuery destination",
  supportLevel: "certified",
  documentationUrl: "https://example.invalid/docs/connectors/destination-bigquery",
  connectionSpecification: {
    type: "object",
    properties: {
      project_id: { type: "string", title: "Project ID", description: "Google Cloud project id" },
      dataset: { type: "string", title: "Dataset", description: "BigQuery dataset id" },
      location: { type: "string", title: "Location", description: "BigQuery location, e.g. US or EU" },
      credentials: { type: "object", title: "Credentials object", description: "Service account credentials object" },
      credentials_json: { type: "string", title: "Service account JSON", format: "password", description: "Service account JSON" },
      key_file: { type: "string", title: "Service account key file", description: "Path to a service account key file" },
      prefix: { type: "string", title: "Table prefix", default: "" },
      batch_size: { type: "integer", title: "Batch size", default: 1000 },
      write_raw: {
        type: "boolean",
        title: "Write raw rows",
        default: true,
        description: "Insert each source record into the _raw table; disable to skip an extra insert per row",
      },
      set_based_writes: {
        type: "boolean",
        title: "Set-based writes",
        default: true,
        description: "Use JSON UNNEST statements instead of streaming row inserts",
      },
    },
    required: ["project_id", "dataset"],
  },
  capabilities: {
    writeModes: ["append", "overwrite", "append_deduped", "overwrite_deduped"],
    transport: ["stdio"],
  },
};

function parseConfig(config: JsonObject): DestinationConfig {
  return destinationConfigSchema.parse(config);
}

const clientCache = new WeakMap<ConnectorContext, BigQuery>();

function clientFor(config: BigQueryConfig, ctx: ConnectorContext): BigQuery {
  const existing = clientCache.get(ctx);
  if (existing) return existing;
  const client = new BigQuery(bigQueryClientOptions(config));
  clientCache.set(ctx, client);
  return client;
}

function datasetFor(client: BigQuery, config: BigQueryConfig): Dataset {
  return client.dataset(config.dataset);
}

function tableFor(client: BigQuery, config: BigQueryConfig, tableId: string): Table {
  return datasetFor(client, config).table(tableId);
}

async function ensureDataset(client: BigQuery, config: BigQueryConfig): Promise<Dataset> {
  const dataset = datasetFor(client, config);
  const [exists] = await dataset.exists();
  if (!exists) await dataset.create({ location: config.location });
  return dataset;
}

async function ensureTable(
  client: BigQuery,
  config: BigQueryConfig,
  tableId: string,
  fields: BigQueryField[],
): Promise<void> {
  const table = tableFor(client, config, tableId);
  const [exists] = await table.exists();
  const schema = { fields: fields as TableField[] };
  if (!exists) {
    await table.create({ schema });
    return;
  }

  const [metadata] = await table.getMetadata();
  const existing = (metadata.schema?.fields ?? []) as TableField[];
  const known = new Set(existing.map((field) => field.name));
  const additions = schema.fields.filter((field) => !known.has(field.name));
  if (additions.length === 0) return;
  await table.setMetadata({ schema: { fields: [...existing, ...additions] } });
}

async function truncate(client: BigQuery, config: BigQueryConfig, tableId: string): Promise<void> {
  const table = tableFor(client, config, tableId);
  const [exists] = await table.exists();
  if (!exists) return;
  await client.query({
    query: `TRUNCATE TABLE ${qualifiedBigQueryTable(config, tableId)}`,
    location: config.location,
  });
}

function coerceValue(schema: JsonSchema, value: JsonValue | undefined): { value: JsonValue; error?: string } {
  if (value === null || value === undefined) return { value: null };
  const type = Array.isArray(schema.type) ? schema.type.find((entry) => entry !== "null") : schema.type;
  if (type === "object") {
    if (typeof value === "object" && !Array.isArray(value)) return { value: JSON.stringify(value) };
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
  if (type === "array") {
    return Array.isArray(value)
      ? { value: JSON.stringify(value) }
      : { value: null, error: "expected a JSON array" };
  }
  if (type === "integer") {
    if (typeof value === "number" && Number.isInteger(value)) return { value };
    if (typeof value === "string" && /^-?\d+$/.test(value)) return { value };
    return { value: null, error: "expected an integer" };
  }
  if (type === "number") {
    if (typeof value === "number" && Number.isFinite(value)) return { value };
    if (typeof value === "string" && value.trim() !== "" && Number.isFinite(Number(value))) {
      return { value };
    }
    return { value: null, error: "expected a number" };
  }
  if (type === "boolean") {
    if (typeof value === "boolean") return { value };
    if (value === "true" || value === "false") return { value: value === "true" };
    return { value: null, error: "expected a boolean" };
  }
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return { value: String(value) };
  }
  return { value: null, error: "expected a scalar value" };
}

function typedRow(
  stream: ConfiguredStream,
  record: RecordMessage,
): { row: Record<string, JsonValue>; errors: Array<{ field: string; message: string }> } {
  const properties = stream.jsonSchema.properties ?? {};
  const fields = fieldsForTable(stream, "typed").filter(
    (field) => !["_extracted_at", "_meta", "_deleted", "_deleted_at"].includes(field.name),
  );
  const row: Record<string, JsonValue> = {};
  const errors: Array<{ field: string; message: string }> = [];
  for (const field of fields) {
    const coerced = coerceValue(properties[field.name] ?? {}, record.data[field.name]);
    if (coerced.error) errors.push({ field: field.name, message: coerced.error });
    row[field.name] = coerced.value;
  }
  row._extracted_at = record.emittedAt;
  row._meta = JSON.stringify(errors.length > 0 ? { errors } : {});
  row._deleted = false;
  row._deleted_at = null;
  return { row, errors };
}

function historyRow(stream: ConfiguredStream, record: RecordMessage): Record<string, JsonValue> {
  const { row } = typedRow(stream, record);
  const history: Record<string, JsonValue> = {};
  for (const field of fieldsForTable(stream, "typed").filter(
    (entry) => !["_extracted_at", "_meta", "_deleted", "_deleted_at"].includes(entry.name),
  )) {
    history[field.name] = row[field.name] ?? null;
  }
  history._extracted_at = record.emittedAt;
  return history;
}

function tombstoneRow(stream: ConfiguredStream, record: RecordMessage): Record<string, JsonValue> {
  const row: Record<string, JsonValue> = {};
  const primaryKey = stream.primaryKey[0] ?? [];
  for (const field of fieldsForTable(stream, "typed").filter(
    (entry) => !["_extracted_at", "_meta", "_deleted", "_deleted_at"].includes(entry.name),
  )) {
    row[field.name] = primaryKey.includes(field.name) ? record.data[field.name] ?? null : null;
  }
  row._extracted_at = record.emittedAt;
  row._meta = JSON.stringify({ deleted: true });
  row._deleted = true;
  row._deleted_at = record.emittedAt;
  return row;
}

function rawRow(record: RecordMessage): Record<string, JsonValue> {
  return {
    _raw_id: randomUUID(),
    _extracted_at: record.emittedAt,
    _data: JSON.stringify(record.data),
  };
}

function chunk<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let index = 0; index < items.length; index += size) chunks.push(items.slice(index, index + size));
  return chunks;
}

async function insertRows(table: Table, rows: Record<string, JsonValue>[]): Promise<void> {
  for (const batch of insertRowBatches(rows)) {
    try {
      await table.insert(batch);
    } catch (error) {
      throw new ConnectorError("destination", `BigQuery insert failed: ${publicError(error)}`, { cause: error });
    }
  }
}

async function mergeRows(
  client: BigQuery,
  config: BigQueryConfig,
  stream: ConfiguredStream,
  tableId: string,
  rows: Record<string, JsonValue>[],
): Promise<void> {
  const primaryKey = stream.primaryKey[0] ?? [];
  if (primaryKey.length === 0) {
    throw new ConnectorError("config", `stream ${stream.name}: deduplicated writes require a primary key`);
  }
  for (const batch of chunk(rows, 200)) {
    for (const sql of mergeSqlBatches(config, stream, tableId, batch, primaryKey)) {
      try {
        await client.query({ query: sql, location: config.location });
      } catch (error) {
        throw new ConnectorError("destination", `BigQuery merge failed: ${publicError(error)}`, { cause: error });
      }
    }
  }
}

async function deleteKeys(
  client: BigQuery,
  config: BigQueryConfig,
  stream: ConfiguredStream,
  tableId: string,
  rows: Record<string, JsonValue>[],
): Promise<void> {
  const primaryKey = stream.primaryKey[0] ?? [];
  if (primaryKey.length === 0 || rows.length === 0) return;
  const keys = rows.map((row) => keyJson(primaryKey, row));
  for (const batch of chunk(keys, 1000)) {
    try {
      await client.query({
        query: deleteKeysSql(config, tableId, primaryKey),
        params: { keys: batch },
        location: config.location,
      });
    } catch (error) {
      throw new ConnectorError("destination", `BigQuery delete failed: ${publicError(error)}`, { cause: error });
    }
  }
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = new BigQuery(bigQueryClientOptions(parsed));
  await client.query({ query: "SELECT 1", location: parsed.location });
  return { status: "SUCCEEDED", message: "connection succeeded" };
}

async function beginStream(config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> {
  const parsed = parseConfig(config);
  const client = clientFor(parsed, ctx);
  await ensureDataset(client, parsed);
  const tableId = bigQueryTableId(parsed, stream.name);
  await ensureTable(client, parsed, tableId, fieldsForTable(stream, "typed"));
  if (parsed.write_raw) {
    await ensureTable(client, parsed, `_raw_${tableId}`, fieldsForTable(stream, "raw"));
  }
  await ensureTable(client, parsed, `${tableId}__history`, fieldsForTable(stream, "history"));

  if (stream.syncMode.write === "overwrite" || stream.syncMode.write === "overwrite_deduped") {
    await truncate(client, parsed, tableId);
    if (parsed.write_raw) await truncate(client, parsed, `_raw_${tableId}`);
    await truncate(client, parsed, `${tableId}__history`);
  }
}

async function writeBatchLegacy(
  config: JsonObject,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  const parsed = parseConfig(config);
  const client = clientFor(parsed, ctx);
  const tableId = bigQueryTableId(parsed, stream.name);
  const batchSize = ctx.batchSize ?? parsed.batch_size;
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const deleteMode = stream.deleteMode ?? "soft";
  const primaryKey = stream.primaryKey[0] ?? [];

  for (const batch of chunk(records, batchSize)) {
    if (parsed.write_raw) {
      await insertRows(tableFor(client, parsed, `_raw_${tableId}`), batch.map(rawRow));
    }

    const normal = batch.filter((record) => record.meta?.deleted !== true);
    const deleted = batch.filter((record) => record.meta?.deleted === true);
    const typed = normal.map((record) => typedRow(stream, record).row);

    if (dedupe) {
      await mergeRows(client, parsed, stream, tableId, typed);
      await insertRows(
        tableFor(client, parsed, `${tableId}__history`),
        normal.map((record) => historyRow(stream, record)),
      );
    } else {
      await insertRows(tableFor(client, parsed, tableId), typed);
    }

    if (deleted.length > 0 && primaryKey.length > 0 && deleteMode !== "ignore") {
      if (deleteMode === "hard") {
        const rows = deleted.map((record) => typedRow(stream, record).row);
        await deleteKeys(client, parsed, stream, tableId, rows);
      } else {
        const tombstones = deleted.map((record) => tombstoneRow(stream, record));
        if (dedupe) {
          await mergeRows(client, parsed, stream, tableId, tombstones);
        } else {
          await insertRows(tableFor(client, parsed, tableId), tombstones);
        }
      }
    }
  }
}

async function insertJsonRows(
  client: BigQuery,
  config: DestinationConfig,
  tableId: string,
  fields: BigQueryField[],
  rows: Array<Record<string, JsonValue>>,
): Promise<void> {
  for (const batch of jsonRowBatches(rows)) {
    try {
      await client.query({
        query: insertJsonSql(config, tableId, fields),
        params: { rows: batch },
        location: config.location,
      });
    } catch (error) {
      throw new ConnectorError("destination", `BigQuery set-based insert failed: ${publicError(error)}`, { cause: error });
    }
  }
}

async function mergeJsonRows(
  client: BigQuery,
  config: DestinationConfig,
  stream: ConfiguredStream,
  tableId: string,
  rows: Array<Record<string, JsonValue>>,
): Promise<void> {
  const primaryKey = stream.primaryKey[0] ?? [];
  if (primaryKey.length === 0) {
    throw new ConnectorError("config", `stream ${stream.name}: deduplicated writes require a primary key`);
  }
  for (const batch of jsonRowBatches(rows)) {
    try {
      await client.query({
        query: mergeJsonSql(config, stream, tableId, primaryKey),
        params: { rows: batch },
        location: config.location,
      });
    } catch (error) {
      throw new ConnectorError("destination", `BigQuery set-based merge failed: ${publicError(error)}`, { cause: error });
    }
  }
}

async function writeBatchSetBased(
  config: DestinationConfig,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  const client = clientFor(config, ctx);
  const tableId = bigQueryTableId(config, stream.name);
  const batchSize = Math.min(ctx.batchSize ?? config.batch_size, 10_000);
  const dedupe = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const deleteMode = stream.deleteMode ?? "soft";
  const primaryKey = stream.primaryKey[0] ?? [];
  const typedFields = fieldsForTable(stream, "typed");
  const historyFields = fieldsForTable(stream, "history");
  const rawFields = fieldsForTable(stream, "raw");

  for (const batch of chunk(records, batchSize)) {
    if (config.write_raw) {
      await insertJsonRows(client, config, `_raw_${tableId}`, rawFields, batch.map(rawRow));
    }

    const normal = batch.filter((record) => record.meta?.deleted !== true);
    const deleted = batch.filter((record) => record.meta?.deleted === true);
    const typed = normal.map((record) => typedRow(stream, record).row);

    if (dedupe) {
      await mergeJsonRows(client, config, stream, tableId, typed);
      await insertJsonRows(
        client,
        config,
        `${tableId}__history`,
        historyFields,
        normal.map((record) => historyRow(stream, record)),
      );
    } else {
      await insertJsonRows(client, config, tableId, typedFields, typed);
    }

    if (deleted.length > 0 && primaryKey.length > 0 && deleteMode !== "ignore") {
      if (deleteMode === "hard") {
        await deleteKeys(
          client,
          config,
          stream,
          tableId,
          deleted.map((record) => typedRow(stream, record).row),
        );
      } else {
        const tombstones = deleted.map((record) => tombstoneRow(stream, record));
        if (dedupe) {
          await mergeJsonRows(client, config, stream, tableId, tombstones);
        } else {
          await insertJsonRows(client, config, tableId, typedFields, tombstones);
        }
      }
    }
  }
}

async function writeBatch(
  config: JsonObject,
  stream: ConfiguredStream,
  records: RecordMessage[],
  ctx: ConnectorContext,
): Promise<void> {
  if (records.length === 0) return;
  const parsed = parseConfig(config);
  if (parsed.set_based_writes) {
    await writeBatchSetBased(parsed, stream, records, ctx);
    return;
  }
  await writeBatchLegacy(config, stream, records, ctx);
}

async function finishStream(_config: JsonObject, _stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> {
  clientCache.delete(ctx);
}

async function clearStream(config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> {
  const parsed = parseConfig(config);
  const client = clientFor(parsed, ctx);
  const tableId = bigQueryTableId(parsed, stream.name);
  try {
    await truncate(client, parsed, tableId);
    if (parsed.write_raw) await truncate(client, parsed, `_raw_${tableId}`);
    await truncate(client, parsed, `${tableId}__history`);
  } finally {
    clientCache.delete(ctx);
  }
}

export const destinationBigQuery: DestinationConnector = {
  spec,
  check,
  beginStream,
  writeBatch,
  finishStream,
  clearStream,
};

export { destinationTableName };
