import type { BigQuery } from "@google-cloud/bigquery";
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
import { CancelledError, ConnectorError, publicError } from "../core/errors.ts";
import { pickFields, toJsonObject } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import {
  bigQueryFilterLiteral,
  bigQueryInformationSchema,
  bigQueryJsonSchema,
  bigQueryValue,
  createBigQueryClient,
  qualifiedBigQueryTableIn,
  quoteIdent,
  type BigQueryConfig,
} from "./bigquery/common.ts";

const sourceConfigSchema = z.object({
  project_id: z.string().min(1),
  dataset: z.string().min(1),
  datasets: z.array(z.string().min(1)).optional(),
  location: z.string().min(1).optional(),
  credentials: z.record(z.string(), z.unknown()).optional(),
  credentials_json: z.string().min(1).optional(),
  key_file: z.string().min(1).optional(),
  prefix: z.string().default(""),
  batch_size: z.number().int().min(1).max(10000).default(1000),
  include_views: z.boolean().default(true),
  exclude_tables: z.array(z.string()).default([]),
});

type SourceConfig = z.infer<typeof sourceConfigSchema>;

interface TableRow {
  namespace: string;
  name: string;
  table_type: string;
}

interface ColumnRow {
  table_schema: string;
  table_name: string;
  column_name: string;
  data_type: string;
  is_nullable: string;
  field_path?: string | null;
}

interface KeyRow {
  table_schema: string;
  table_name: string;
  column_name: string;
}

interface FullRefreshState {
  primary_key?: JsonValue;
  offset?: number;
  done?: boolean;
}

interface IncrementalState {
  cursor?: JsonValue;
  primary_key?: JsonValue[];
}

const CURSOR_NAME_PRIORITY = ["updated_at", "updated", "modified_at", "modified", "created_at", "id"];

const spec: ConnectorSpec = {
  name: "source-bigquery",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Google BigQuery source with dataset discovery, paged full refresh, and cursor incremental reads",
  supportLevel: "certified",
  documentationUrl: "https://example.invalid/docs/connectors/source-bigquery",
  connectionSpecification: {
    type: "object",
    properties: {
      project_id: { type: "string", title: "Project ID", description: "Google Cloud project id" },
      dataset: { type: "string", title: "Dataset", description: "Default BigQuery dataset to read" },
      datasets: { type: "array", title: "Additional datasets", items: { type: "string" }, description: "Additional datasets to discover" },
      location: { type: "string", title: "Location", description: "BigQuery location, e.g. US or EU" },
      credentials: { type: "object", title: "Credentials object", description: "Service account credentials object" },
      credentials_json: { type: "string", title: "Service account JSON", format: "password", description: "Service account JSON" },
      key_file: { type: "string", title: "Service account key file", description: "Path to a service account key file" },
      batch_size: { type: "integer", title: "Batch size", default: 1000 },
      include_views: { type: "boolean", title: "Include views", default: true },
      exclude_tables: { type: "array", title: "Exclude tables", items: { type: "string" } },
    },
    required: ["project_id", "dataset"],
  },
  capabilities: { readModes: ["full_refresh", "incremental"], transport: ["stdio"] },
};

function parseConfig(config: JsonObject): SourceConfig {
  return sourceConfigSchema.parse(config);
}

function resolveDatasets(config: SourceConfig): string[] {
  const datasets = [config.dataset, ...(config.datasets ?? [])];
  return [...new Set(datasets.map((dataset) => dataset.trim()).filter(Boolean))];
}

function sortCursorCandidates(names: string[]): string[] {
  const rank = (name: string): number => {
    const index = CURSOR_NAME_PRIORITY.indexOf(name.toLowerCase());
    return index === -1 ? CURSOR_NAME_PRIORITY.length : index;
  };
  return [...names].sort((a, b) => rank(a) - rank(b) || a.localeCompare(b));
}

function isCursorCandidate(schema: JsonSchema): boolean {
  const type = Array.isArray(schema.type) ? schema.type.find((entry) => entry !== "null") : schema.type;
  if (type === "integer" || type === "number") return true;
  return type === "string" && ["date", "date-time", "time"].includes(schema.format ?? "");
}

async function queryRows<T>(
  client: BigQuery,
  config: BigQueryConfig,
  query: string,
  params?: Record<string, unknown>,
): Promise<T[]> {
  try {
    const [rows] = await client.query({ query, params, location: config.location });
    return rows as T[];
  } catch (error) {
    throw new ConnectorError("transient", `BigQuery query failed: ${publicError(error)}`, { cause: error });
  }
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = createBigQueryClient(parsed);
  await queryRows(client, parsed, "SELECT 1");
  return { status: "SUCCEEDED", message: "connection succeeded" };
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const client = createBigQueryClient(parsed);
  const excluded = new Set(parsed.exclude_tables.map((name) => name.toLowerCase()));
  const streams: StreamSchema[] = [];

  for (const dataset of resolveDatasets(parsed)) {
    const tableFilter = parsed.include_views
      ? "('BASE TABLE', 'EXTERNAL', 'VIEW', 'MATERIALIZED VIEW')"
      : "('BASE TABLE', 'EXTERNAL')";
    const relations = await queryRows<TableRow>(
      client,
      parsed,
      `select table_schema as \`namespace\`, table_name as \`name\`, table_type
       from ${bigQueryInformationSchema(parsed, dataset, "TABLES")}
       where table_type in ${tableFilter}
       order by table_schema, table_name`,
    );
    const columns = await queryRows<ColumnRow>(
      client,
      parsed,
      `select table_schema, table_name, column_name, data_type, is_nullable, field_path
       from ${bigQueryInformationSchema(parsed, dataset, "COLUMNS")}
       order by table_schema, table_name, ordinal_position`,
    );

    let keys: KeyRow[] = [];
    try {
      keys = await queryRows<KeyRow>(
        client,
        parsed,
        `select tc.table_schema, tc.table_name, kcu.column_name
         from ${bigQueryInformationSchema(parsed, dataset, "TABLE_CONSTRAINTS")} tc
         join ${bigQueryInformationSchema(parsed, dataset, "KEY_COLUMN_USAGE")} kcu
           on kcu.constraint_name = tc.constraint_name
          and kcu.table_schema = tc.table_schema
          and kcu.table_name = tc.table_name
         where tc.constraint_type = 'PRIMARY KEY'
         order by tc.table_schema, tc.table_name, kcu.ordinal_position`,
      );
    } catch {
      // Primary keys are optional metadata in BigQuery; discovery proceeds without them.
      keys = [];
    }

    const primaryKeys = new Map<string, string[]>();
    for (const row of keys) {
      const key = `${row.table_schema}.${row.table_name}`;
      primaryKeys.set(key, [...(primaryKeys.get(key) ?? []), row.column_name]);
    }

    const columnsByTable = new Map<string, ColumnRow[]>();
    for (const row of columns) {
      if (row.field_path && row.field_path !== row.column_name) continue;
      const key = `${row.table_schema}.${row.table_name}`;
      columnsByTable.set(key, [...(columnsByTable.get(key) ?? []), row]);
    }

    for (const relation of relations) {
      if (excluded.has(relation.name.toLowerCase())) continue;
      const key = `${relation.namespace}.${relation.name}`;
      const tableColumns = columnsByTable.get(key) ?? [];
      if (tableColumns.length === 0) continue;
      const properties: Record<string, JsonSchema> = {};
      for (const column of tableColumns) {
        properties[column.column_name] = bigQueryJsonSchema(column);
      }
      const primaryKey = primaryKeys.get(key) ?? [];
      const cursorCandidates = sortCursorCandidates(
        tableColumns.filter((column) => isCursorCandidate(properties[column.column_name]!)).map((column) => column.column_name),
      );
      streams.push({
        name: relation.name,
        namespace: relation.namespace,
        jsonSchema: { type: "object", properties },
        primaryKey: primaryKey.length > 0 ? [primaryKey] : [],
        cursorFields: cursorCandidates,
        supportedReadModes: ["full_refresh", "incremental"],
        isResumable: relation.table_type.toUpperCase() === "BASE TABLE" && primaryKey.length > 0,
      });
    }
  }
  return { streams: streams.sort((a, b) => a.namespace.localeCompare(b.namespace) || a.name.localeCompare(b.name)) };
}

async function* read(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  const parsed = parseConfig(config);
  const client = createBigQueryClient(parsed);
  for (const stream of streams) {
    if (ctx.signal.aborted) throw new CancelledError();
    const state = states.get(streamKey(stream.namespace, stream.name));
    yield* readStream(client, parsed, stream, state, ctx);
  }
}

function fullRefreshState(state: StreamState | undefined): FullRefreshState {
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { full_refresh?: FullRefreshState };
    if (data.full_refresh && !data.full_refresh.done) return data.full_refresh;
  }
  return {};
}

function incrementalState(state: StreamState | undefined): IncrementalState {
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { incremental?: IncrementalState };
    if (data.incremental) return data.incremental;
  }
  return {};
}

function recordsFor(stream: ConfiguredStream, rows: Array<Record<string, unknown>>): ReadBatch["records"] {
  const emittedAt = new Date().toISOString();
  return rows.map((row) => ({
    stream: stream.name,
    namespace: stream.namespace,
    data: pickFields(toJsonObject(bigQueryValue(row)), stream.selectedFields),
    emittedAt,
  }));
}

function keysetPredicate(
  fields: string[],
  values: JsonValue[],
  properties: Record<string, JsonSchema>,
): string {
  const parts = fields.map((field, index) => {
    const clauses = fields.slice(0, index).map((previous, offset) =>
      `${quoteIdent(previous)} = ${bigQueryFilterLiteral(values[offset], properties[previous] ?? {})}`,
    );
    clauses.push(`${quoteIdent(field)} > ${bigQueryFilterLiteral(values[index], properties[field] ?? {})}`);
    return `(${clauses.join(" and ")})`;
  });
  return `(${parts.join(" or ")})`;
}

async function* readFullRefresh(
  client: BigQuery,
  config: BigQueryConfig,
  stream: ConfiguredStream,
  table: string,
  selectList: string,
  batchSize: number,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const fullState = fullRefreshState(state);
  const primaryKey = stream.primaryKey[0] ?? [];
  const properties = stream.jsonSchema.properties ?? {};

  if (primaryKey.length > 0) {
    const pkIdents = primaryKey.map(quoteIdent);
    const order = pkIdents.map((column) => `${column} asc`).join(", ");
    let lastPk = Array.isArray(fullState.primary_key) ? fullState.primary_key : [];
    if (lastPk.length !== primaryKey.length) lastPk = [];

    for (;;) {
      if (ctx.signal.aborted) throw new CancelledError();
      const where = lastPk.length > 0 ? `where ${keysetPredicate(primaryKey, lastPk, properties)}` : "";
      const rows = await queryRows<Record<string, unknown>>(
        client,
        config,
        `select ${selectList} from ${table} ${where} order by ${order} limit ${batchSize}`,
      );
      if (rows.length === 0) {
        yield { records: [], state: { version: 1, data: { full_refresh: { done: true } } } };
        return;
      }
      const lastRow = rows[rows.length - 1]!;
      lastPk = primaryKey.map((field) => bigQueryValue(lastRow[field]));
      yield {
        records: recordsFor(stream, rows),
        state: { version: 1, data: { full_refresh: { primary_key: lastPk } } },
      };
      if (rows.length < batchSize) {
        yield {
          records: [],
          state: { version: 1, data: { full_refresh: { primary_key: lastPk, done: true } } },
        };
        return;
      }
    }
  }

  let offset = fullState.offset ?? 0;
  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    const rows = await queryRows<Record<string, unknown>>(
      client,
      config,
      `select ${selectList} from ${table} order by 1 limit ${batchSize} offset ${offset}`,
    );
    if (rows.length === 0) {
      yield { records: [], state: { version: 1, data: { full_refresh: { done: true } } } };
      return;
    }
    offset += rows.length;
    yield {
      records: recordsFor(stream, rows),
      state: { version: 1, data: { full_refresh: { offset } } },
    };
    if (rows.length < batchSize) {
      yield { records: [], state: { version: 1, data: { full_refresh: { offset, done: true } } } };
      return;
    }
  }
}

async function* readIncremental(
  client: BigQuery,
  config: BigQueryConfig,
  stream: ConfiguredStream,
  table: string,
  selectList: string,
  batchSize: number,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const cursor = stream.cursor!;
  const cursorIdent = quoteIdent(cursor);
  const properties = stream.jsonSchema.properties ?? {};
  const primaryKey = stream.primaryKey[0] ?? [];
  const pkIdents = primaryKey.map(quoteIdent);
  const initial = incrementalState(state);
  let lastCursor: JsonValue | undefined = initial.cursor;
  let lastPk: JsonValue[] = Array.isArray(initial.primary_key) ? initial.primary_key : [];
  if (lastPk.length !== pkIdents.length) lastPk = [];
  if (lastCursor !== undefined && primaryKey.length === 0) {
    ctx.logger(
      "WARN",
      `stream ${stream.name}: incremental sync without a primary key may skip rows that share a cursor value at a page boundary`,
    );
  }

  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    const order = [cursorIdent, ...pkIdents].map((column) => `${column} asc`).join(", ");
    let where: string;
    if (lastCursor === undefined) {
      where = `where ${cursorIdent} is not null`;
    } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
      const cursorLiteral = bigQueryFilterLiteral(lastCursor, properties[cursor] ?? {});
      const pkPart = keysetPredicate(primaryKey, lastPk, properties);
      where = `where (${cursorIdent} > ${cursorLiteral} or (${cursorIdent} = ${cursorLiteral} and ${pkPart}))`;
    } else {
      where = `where ${cursorIdent} > ${bigQueryFilterLiteral(lastCursor, properties[cursor] ?? {})}`;
    }
    const rows = await queryRows<Record<string, unknown>>(
      client,
      config,
      `select ${selectList} from ${table} ${where} order by ${order} limit ${batchSize}`,
    );
    if (rows.length === 0) return;
    const lastRow = rows[rows.length - 1]!;
    lastCursor = bigQueryValue(lastRow[cursor]);
    lastPk = primaryKey.map((field) => bigQueryValue(lastRow[field]));
    yield {
      records: recordsFor(stream, rows),
      state: { version: 1, data: { incremental: { cursor: lastCursor, primary_key: lastPk } } },
    };
    if (rows.length < batchSize) return;
  }
}

async function* readStream(
  client: BigQuery,
  config: BigQueryConfig,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const properties = stream.jsonSchema.properties ?? {};
  const columns = Object.keys(properties);
  if (columns.length === 0) {
    throw new ConnectorError("schema", `stream ${stream.name} has no discovered columns`);
  }
  const table = qualifiedBigQueryTableIn(config, stream.namespace, stream.name);
  const selectList = columns.map(quoteIdent).join(", ");
  const batchSize = Math.max(1, Math.floor(ctx.batchSize ?? config.batch_size));

  if (stream.syncMode.read === "incremental") {
    if (!stream.cursor) throw new ConnectorError("config", `stream ${stream.name}: incremental requires a cursor`);
    yield* readIncremental(client, config, stream, table, selectList, batchSize, state, ctx);
    return;
  }
  yield* readFullRefresh(client, config, stream, table, selectList, batchSize, state, ctx);
}

async function countRecords(
  config: JsonObject,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): Promise<number | null> {
  const parsed = parseConfig(config);
  if (ctx.signal.aborted) throw new CancelledError();
  const client = createBigQueryClient(parsed);
  const properties = stream.jsonSchema.properties ?? {};
  const table = qualifiedBigQueryTableIn(parsed, stream.namespace, stream.name);
  let where = "";
  if (stream.syncMode.read === "incremental") {
    if (!stream.cursor) return null;
    const cursorIdent = quoteIdent(stream.cursor);
    const primaryKey = stream.primaryKey[0] ?? [];
    const pkIdents = primaryKey.map(quoteIdent);
    const initial = incrementalState(state);
    let lastCursor = initial.cursor;
    let lastPk = Array.isArray(initial.primary_key) ? initial.primary_key : [];
    if (lastPk.length !== pkIdents.length) lastPk = [];
    if (lastCursor === undefined) {
      where = `where ${cursorIdent} is not null`;
    } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
      const cursorLiteral = bigQueryFilterLiteral(lastCursor, properties[stream.cursor] ?? {});
      const pkPart = keysetPredicate(primaryKey, lastPk, properties);
      where = `where (${cursorIdent} > ${cursorLiteral} or (${cursorIdent} = ${cursorLiteral} and ${pkPart}))`;
    } else {
      where = `where ${cursorIdent} > ${bigQueryFilterLiteral(lastCursor, properties[stream.cursor] ?? {})}`;
    }
  }
  const rows = await queryRows<{ record_count: number | string }>(
    client,
    parsed,
    `select count(*) as record_count from ${table} ${where}`,
  );
  return Number(rows[0]?.record_count ?? 0);
}

export const sourceBigQuery: SourceConnector = {
  spec,
  check,
  discover,
  countRecords,
  read,
};

