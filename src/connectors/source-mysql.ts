import { z } from "zod";
import type { Connection, RowDataPacket } from "mysql2/promise";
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
import { ConnectorError, CancelledError } from "../core/errors.ts";
import { pickFields, toJsonObject, toJsonValue } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import {
  columnJsonSchema,
  connectMysql,
  databaseName,
  isCursorCandidate,
  mysqlConnectionBudget,
  mysqlConnectionSchema,
  qualified,
  quoteIdent,
  sortCursorCandidates,
} from "./mysql/common.ts";

const sourceConfigSchema = mysqlConnectionSchema.and(
  z.object({
    schemas: z.array(z.string().min(1)).optional(),
    batch_size: z.number().int().min(1).max(10000).default(1000),
    include_views: z.boolean().default(true),
    exclude_tables: z.array(z.string()).default([]),
  }),
);

type SourceConfig = z.infer<typeof sourceConfigSchema>;

interface RelationRow extends RowDataPacket {
  namespace: string;
  name: string;
  table_type: string;
}

interface ColumnRow extends RowDataPacket {
  table_schema: string;
  table_name: string;
  column_name: string;
  data_type: string;
  column_type: string;
  is_nullable: string;
}

interface KeyRow extends RowDataPacket {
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

const spec: ConnectorSpec = {
  name: "source-mysql",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "MySQL database source with discovery, full refresh, and cursor incremental reads",
  supportLevel: "certified",
  documentationUrl: "https://example.invalid/docs/connectors/source-mysql",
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
          "Maximum simultaneous MySQL connections this source may use during a sync. When set, it overrides the app's default stream concurrency; leave it empty to use the default. Set it below the account's MAX_USER_CONNECTIONS. If the destination uses the same account, set the budget on both; Gasbyte combines them and reserves one connection for DDL. Worker concurrency multiplies this budget.",
      },
      schemas: { type: "array", items: { type: "string" } },
      batch_size: { type: "integer", default: 1000 },
      include_views: { type: "boolean", default: true },
      exclude_tables: { type: "array", items: { type: "string" } },
    },
    required: [],
  },
  capabilities: { readModes: ["full_refresh", "incremental"], transport: ["stdio"] },
};

function parseConfig(config: JsonObject): SourceConfig {
  return sourceConfigSchema.parse(config);
}

function resolveSchemas(config: SourceConfig): string[] {
  if (config.schemas && config.schemas.length > 0) return config.schemas;
  const database = databaseName(config);
  if (!database) {
    throw new ConnectorError("config", "provide schemas or a database in the connection");
  }
  return [database];
}

function placeholders(count: number): string {
  return Array.from({ length: count }, () => "?").join(", ");
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = await connectMysql(parsed);
  try {
    await client.query("select 1");
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } finally {
    await client.end();
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const schemas = resolveSchemas(parsed);
  const client = await connectMysql(parsed);
  try {
    const schemaParams = placeholders(schemas.length);
    const [relations] = await client.query<RelationRow[]>(
      `select table_schema as \`namespace\`, table_name as \`name\`, table_type as \`table_type\`
       from information_schema.tables
       where table_schema in (${schemaParams})
         and table_type in (${parsed.include_views ? "'BASE TABLE', 'VIEW'" : "'BASE TABLE'"})
       order by table_schema, table_name`,
      schemas,
    );
    const excluded = new Set(parsed.exclude_tables.map((name) => name.toLowerCase()));
    const [columns] = await client.query<ColumnRow[]>(
      `select table_schema as \`table_schema\`, table_name as \`table_name\`, column_name as \`column_name\`,
              data_type as \`data_type\`, column_type as \`column_type\`, is_nullable as \`is_nullable\`
       from information_schema.columns
       where table_schema in (${schemaParams})
       order by table_schema, table_name, ordinal_position`,
      schemas,
    );
    const [keys] = await client.query<KeyRow[]>(
      `select table_schema as \`table_schema\`, table_name as \`table_name\`, column_name as \`column_name\`
       from information_schema.statistics
       where table_schema in (${schemaParams}) and index_name = 'PRIMARY'
       order by table_schema, table_name, seq_in_index`,
      schemas,
    );
    // Some MySQL-compatible gateways expose PRIMARY in constraint metadata but
    // not in STATISTICS. Merge both so discovered streams always carry the key.
    let constraintKeys: KeyRow[] = [];
    try {
      [constraintKeys] = await client.query<KeyRow[]>(
        `select tc.table_schema as \`table_schema\`, tc.table_name as \`table_name\`, kcu.column_name as \`column_name\`
         from information_schema.table_constraints tc
         join information_schema.key_column_usage kcu
           on kcu.constraint_schema = tc.constraint_schema
          and kcu.constraint_name = tc.constraint_name
          and kcu.table_schema = tc.table_schema
          and kcu.table_name = tc.table_name
         where tc.constraint_type = 'PRIMARY KEY' and tc.table_schema in (${schemaParams})
         order by tc.table_schema, tc.table_name, kcu.ordinal_position`,
        schemas,
      );
    } catch {
      // STATISTICS already supplied any keys this server exposes.
    }

    const primaryKeys = new Map<string, string[]>();
    const seenKeys = new Set<string>();
    for (const row of [...keys, ...constraintKeys]) {
      const key = `${row.table_schema}.${row.table_name}`;
      const identity = `${key}.${row.column_name}`;
      if (seenKeys.has(identity)) continue;
      seenKeys.add(identity);
      primaryKeys.set(key, [...(primaryKeys.get(key) ?? []), row.column_name]);
    }

    const columnsByTable = new Map<string, ColumnRow[]>();
    for (const row of columns) {
      const key = `${row.table_schema}.${row.table_name}`;
      columnsByTable.set(key, [...(columnsByTable.get(key) ?? []), row]);
    }

    const streams: StreamSchema[] = [];
    for (const relation of relations) {
      if (excluded.has(relation.name.toLowerCase())) continue;
      const key = `${relation.namespace}.${relation.name}`;
      const tableColumns = columnsByTable.get(key) ?? [];
      if (tableColumns.length === 0) continue;
      const properties: Record<string, JsonSchema> = {};
      for (const column of tableColumns) {
        properties[column.column_name] = columnJsonSchema(column);
      }
      const cursorCandidates = sortCursorCandidates(
        tableColumns.filter((column) => isCursorCandidate(column)).map((column) => column.column_name),
      );
      const primaryKey = primaryKeys.get(key) ?? [];
      streams.push({
        name: relation.name,
        namespace: relation.namespace,
        jsonSchema: { type: "object", properties },
        primaryKey: primaryKey.length > 0 ? [primaryKey] : [],
        cursorFields: cursorCandidates,
        supportedReadModes: ["full_refresh", "incremental"],
        isResumable: relation.table_type === "BASE TABLE" && primaryKey.length > 0,
      });
    }
    return { streams };
  } finally {
    await client.end();
  }
}

async function* read(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  const parsed = parseConfig(config);
  const client = await connectMysql(parsed);
  try {
    for (const stream of streams) {
      if (ctx.signal.aborted) throw new CancelledError();
      const state = states.get(streamKey(stream.namespace, stream.name));
      yield* readStream(client, parsed, stream, state, ctx);
    }
  } finally {
    await client.end();
  }
}

async function* readStream(
  client: Connection,
  config: SourceConfig,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const table = qualified(stream.namespace, stream.name);
  const schemaProps = stream.jsonSchema.properties ?? {};
  const columns = Object.keys(schemaProps);
  if (columns.length === 0) {
    throw new ConnectorError("schema", `stream ${stream.name} has no discovered columns`);
  }
  const selectList = columns.map(quoteIdent).join(", ");
  const batchSize = ctx.batchSize ?? config.batch_size;

  if (stream.syncMode.read === "incremental") {
    if (!stream.cursor) throw new ConnectorError("config", `stream ${stream.name}: incremental requires a cursor`);
    yield* readIncremental(client, table, selectList, batchSize, stream, state, ctx);
    return;
  }
  yield* readFullRefresh(client, table, selectList, batchSize, stream, state, ctx);
}

function fullRefreshState(state: StreamState | undefined): FullRefreshState {
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { full_refresh?: FullRefreshState };
    // A completed full refresh restarts from the beginning on the next run.
    if (data.full_refresh && !data.full_refresh.done) return data.full_refresh;
  }
  return {};
}

function recordsFor(stream: ConfiguredStream, rows: RowDataPacket[]): ReadBatch["records"] {
  const emittedAt = new Date().toISOString();
  return rows.map((row) => ({
    stream: stream.name,
    namespace: stream.namespace,
    data: pickFields(toJsonObject(row), stream.selectedFields),
    emittedAt,
  }));
}

async function* readFullRefresh(
  client: Connection,
  table: string,
  selectList: string,
  batchSize: number,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const fullState = fullRefreshState(state);
  const primaryKey = stream.primaryKey[0] ?? [];

  // Keyset paging survives inserts and deletes; offset paging is the fallback for tables without a key.
  if (primaryKey.length > 0) {
    const pkIdents = primaryKey.map(quoteIdent);
    const order = pkIdents.map((column) => `${column} asc`).join(", ");
    let lastPk = Array.isArray(fullState.primary_key) ? fullState.primary_key : [];
    if (lastPk.length !== primaryKey.length) lastPk = [];

    for (;;) {
      if (ctx.signal.aborted) throw new CancelledError();
      let rows: RowDataPacket[];
      if (lastPk.length === 0) {
        [rows] = await client.query<RowDataPacket[]>(
          `select ${selectList} from ${table} order by ${order} limit ?`,
          [batchSize],
        );
      } else if (primaryKey.length === 1) {
        [rows] = await client.query<RowDataPacket[]>(
          `select ${selectList} from ${table}
           where ${pkIdents[0]} > ?
           order by ${order}
           limit ?`,
          [...lastPk, batchSize],
        );
      } else {
        [rows] = await client.query<RowDataPacket[]>(
          `select ${selectList} from ${table}
           where (${pkIdents.join(", ")}) > (${placeholders(primaryKey.length)})
           order by ${order}
           limit ?`,
          [...lastPk, batchSize],
        );
      }
      if (rows.length === 0) {
        yield { records: [], state: { version: 1, data: { full_refresh: { done: true } } } };
        return;
      }
      lastPk = primaryKey.map((field) => toJsonValue(rows[rows.length - 1]![field]));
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
    const [rows] = await client.query<RowDataPacket[]>(
      `select ${selectList} from ${table} order by 1 limit ? offset ?`,
      [batchSize, offset],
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
  client: Connection,
  table: string,
  selectList: string,
  batchSize: number,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  const cursor = stream.cursor!;
  const cursorIdent = quoteIdent(cursor);
  const primaryKey = stream.primaryKey[0] ?? [];
  const pkIdents = primaryKey.map(quoteIdent);

  let lastCursor: JsonValue | undefined;
  let lastPk: JsonValue[] = [];
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { incremental?: IncrementalState };
    if (data.incremental) {
      lastCursor = data.incremental.cursor;
      lastPk = Array.isArray(data.incremental.primary_key) ? data.incremental.primary_key : [];
    }
  }
  if (lastPk.length !== pkIdents.length) lastPk = [];
  if (ctx.logger && lastCursor !== undefined && primaryKey.length === 0) {
    ctx.logger(
      "WARN",
      `stream ${stream.name}: incremental sync without a primary key may skip rows that share a cursor value at a page boundary`,
    );
  }

  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    let rows: RowDataPacket[];
    if (lastCursor === undefined) {
      [rows] = await client.query<RowDataPacket[]>(
        `select ${selectList} from ${table}
         where ${cursorIdent} is not null
         order by ${cursorIdent} asc${pkIdents.length ? `, ${pkIdents.join(", ")} asc` : ""}
         limit ?`,
        [batchSize],
      );
    } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
      const tupleLeft = [cursorIdent, ...pkIdents].join(", ");
      const tupleRight = placeholders(1 + pkIdents.length);
      [rows] = await client.query<RowDataPacket[]>(
        `select ${selectList} from ${table}
         where (${tupleLeft}) > (${tupleRight})
           and ${cursorIdent} is not null
         order by ${cursorIdent} asc, ${pkIdents.join(", ")} asc
         limit ?`,
        [lastCursor, ...lastPk, batchSize],
      );
    } else {
      [rows] = await client.query<RowDataPacket[]>(
        `select ${selectList} from ${table}
         where ${cursorIdent} > ?
         order by ${cursorIdent} asc
         limit ?`,
        [lastCursor, batchSize],
      );
    }

    if (rows.length === 0) return;
    const lastRow = rows[rows.length - 1]!;
    lastCursor = toJsonValue(lastRow[cursor]);
    lastPk = primaryKey.map((field) => toJsonValue(lastRow[field]));
    yield {
      records: recordsFor(stream, rows),
      state: { version: 1, data: { incremental: { cursor: lastCursor, primary_key: lastPk } } },
    };
    if (rows.length < batchSize) return;
  }
}

async function countRecords(
  config: JsonObject,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): Promise<number | null> {
  const parsed = parseConfig(config);
  const client = await connectMysql(parsed);
  try {
    if (ctx.signal.aborted) throw new CancelledError();
    const table = qualified(stream.namespace, stream.name);
    let where = "";
    const params: unknown[] = [];
    if (stream.syncMode.read === "incremental") {
      if (!stream.cursor) return null;
      const cursorIdent = quoteIdent(stream.cursor);
      const primaryKey = stream.primaryKey[0] ?? [];
      const pkIdents = primaryKey.map(quoteIdent);
      let lastCursor: JsonValue | undefined;
      let lastPk: JsonValue[] = [];
      if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
        const data = state.data as { incremental?: IncrementalState };
        if (data.incremental) {
          lastCursor = data.incremental.cursor;
          lastPk = Array.isArray(data.incremental.primary_key) ? data.incremental.primary_key : [];
        }
      }
      if (lastPk.length !== pkIdents.length) lastPk = [];
      if (lastCursor === undefined) {
        where = `where ${cursorIdent} is not null`;
      } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
        const tupleLeft = [cursorIdent, ...pkIdents].join(", ");
        const tupleRight = placeholders(1 + pkIdents.length);
        params.push(lastCursor, ...lastPk);
        where = `where (${tupleLeft}) > (${tupleRight}) and ${cursorIdent} is not null`;
      } else {
        params.push(lastCursor);
        where = `where ${cursorIdent} > ?`;
      }
    }
    const [rows] = await client.query<RowDataPacket[]>(
      `select count(*) as count from ${table} ${where}`,
      params,
    );
    return Number(rows[0]?.count ?? 0);
  } finally {
    await client.end();
  }
}

export const sourceMysql: SourceConnector = {
  spec,
  check,
  discover,
  connectionBudget: mysqlConnectionBudget,
  countRecords,
  read,
};
