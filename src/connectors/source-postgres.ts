import { z } from "zod";
import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  JsonObject,
  JsonSchema,
  ReadBatch,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { ConnectorError, CancelledError, errorMessage } from "../core/errors.ts";
import type pg from "pg";
import { pickFields, toJsonObject, toJsonValue } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import {
  columnJsonSchema,
  connectPg,
  isCursorCandidate,
  parsePgConnection,
  pgConnectionSchema,
  qualified,
  quoteIdent,
  rowToJson,
  scalarValue,
  sortCursorCandidates,
} from "./postgres/common.ts";

const sourceConfigSchema = pgConnectionSchema.and(
  z.object({
    schemas: z.array(z.string().min(1)).default(["public"]),
    batch_size: z.number().int().min(1).max(10000).default(1000),
    include_views: z.boolean().default(true),
    exclude_tables: z.array(z.string()).default([]),
  }),
);

type SourceConfig = z.infer<typeof sourceConfigSchema>;

interface ColumnRow {
  table_schema: string;
  table_name: string;
  column_name: string;
  data_type: string;
  udt_name: string;
  is_nullable: string;
}

interface RelationRow {
  namespace: string;
  name: string;
  relkind: string;
}

interface FullRefreshState {
  ctid?: string;
  offset?: number;
  done?: boolean;
}

interface IncrementalState {
  cursor: unknown;
  primary_key?: unknown[];
}

const spec: ConnectorSpec = {
  name: "source-postgres",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  documentationUrl: "https://example.invalid/docs/connectors/source-postgres",
  connectionSpecification: {
    type: "object",
    properties: {
      url: { type: "string", description: "postgres://user:pass@host:5432/db" },
      host: { type: "string" },
      port: { type: "integer", default: 5432 },
      database: { type: "string" },
      user: { type: "string" },
      password: { type: "string", format: "password" },
      ssl: { type: "boolean", default: false },
      schemas: { type: "array", items: { type: "string" }, default: ["public"] },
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

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    await client.query("select 1");
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } finally {
    await client.end();
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    const relations = await client.query<RelationRow>(
      `select n.nspname as namespace, c.relname as name, c.relkind::text as relkind
       from pg_class c
       join pg_namespace n on n.oid = c.relnamespace
       where n.nspname = any($1)
         and c.relkind = any($2::"char"[])
       order by n.nspname, c.relname`,
      [parsed.schemas, parsed.include_views ? ["r", "p", "v", "m"] : ["r", "p"]],
    );
    const excluded = new Set(parsed.exclude_tables.map((name) => name.toLowerCase()));
    const columns = await client.query<ColumnRow>(
      `select table_schema, table_name, column_name, data_type, udt_name, is_nullable
       from information_schema.columns
       where table_schema = any($1)
       order by table_schema, table_name, ordinal_position`,
      [parsed.schemas],
    );
    const keys = await client.query<{ table_schema: string; table_name: string; column_name: string }>(
      `select tc.table_schema, tc.table_name, kcu.column_name
       from information_schema.table_constraints tc
       join information_schema.key_column_usage kcu
         on kcu.constraint_name = tc.constraint_name and kcu.constraint_schema = tc.constraint_schema
       where tc.constraint_type = 'PRIMARY KEY' and tc.table_schema = any($1)
       order by tc.table_schema, tc.table_name, kcu.ordinal_position`,
      [parsed.schemas],
    );

    const primaryKeys = new Map<string, string[]>();
    for (const row of keys.rows) {
      const key = `${row.table_schema}.${row.table_name}`;
      primaryKeys.set(key, [...(primaryKeys.get(key) ?? []), row.column_name]);
    }

    const columnsByTable = new Map<string, ColumnRow[]>();
    for (const row of columns.rows) {
      const key = `${row.table_schema}.${row.table_name}`;
      columnsByTable.set(key, [...(columnsByTable.get(key) ?? []), row]);
    }

    const streams: StreamSchema[] = [];
    for (const relation of relations.rows) {
      if (excluded.has(relation.name.toLowerCase())) continue;
      const key = `${relation.namespace}.${relation.name}`;
      const tableColumns = columnsByTable.get(key) ?? [];
      if (tableColumns.length === 0) continue;
      const properties: Record<string, JsonSchema> = {};
      for (const column of tableColumns) {
        properties[column.column_name] = columnJsonSchema(column);
      }
      const cursorCandidates = sortCursorCandidates(
        tableColumns.filter(isCursorCandidate).map((column) => column.column_name),
      );
      const primaryKey = primaryKeys.get(key) ?? [];
      streams.push({
        name: relation.name,
        namespace: relation.namespace,
        jsonSchema: { type: "object", properties },
        primaryKey: primaryKey.length > 0 ? [primaryKey] : [],
        cursorFields: cursorCandidates,
        supportedReadModes: ["full_refresh", "incremental"],
        isResumable: relation.relkind === "r" || relation.relkind === "p",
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
  const client = await connectPg(parsed);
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
  client: pg.Client,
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

async function* readFullRefresh(
  client: pg.Client,
  table: string,
  selectList: string,
  batchSize: number,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  let fullState: FullRefreshState = {};
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { full_refresh?: FullRefreshState };
    // A completed full refresh restarts from the beginning on the next run.
    if (data.full_refresh && !data.full_refresh.done) fullState = data.full_refresh;
  }

  const useCtid = stream.isResumable;
  let ctid = fullState.ctid ?? "(0,0)";
  let offset = fullState.offset ?? 0;
  let first = fullState.ctid === undefined;

  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    const rows = useCtid
      ? await client.query<Record<string, unknown>>(
          `select ctid::text as "__ctid", ${selectList} from ${table}
           where ctid ${first ? ">=" : ">"} $1::tid
           order by ctid
           limit $2`,
          [ctid, batchSize],
        )
      : await client.query<Record<string, unknown>>(
          `select ${selectList} from ${table} order by 1 limit $1 offset $2`,
          [batchSize, offset],
        );
    if (rows.rows.length === 0) {
      yield { records: [], state: { version: 1, data: { full_refresh: { done: true } } } };
      return;
    }
    first = false;
    const records = rows.rows.map((row) => {
      const data = { ...row };
      const ctidValue = data.__ctid;
      delete data.__ctid;
      const json = toJsonObject(data);
      return {
        stream: stream.name,
        namespace: stream.namespace,
        data: pickFields(json, stream.selectedFields),
        emittedAt: new Date().toISOString(),
        meta: ctidValue === undefined ? undefined : { ctid: String(ctidValue) },
      };
    });
    if (useCtid) {
      ctid = String(rows.rows[rows.rows.length - 1]!.__ctid);
      fullState = { ctid };
    } else {
      offset += rows.rows.length;
      fullState = { offset };
    }
    yield {
      records,
      state: { version: 1, data: toJsonValue({ full_refresh: fullState }) },
    };
    if (rows.rows.length < batchSize) {
      yield { records: [], state: { version: 1, data: toJsonValue({ full_refresh: { ...fullState, done: true } }) } };
      return;
    }
  }
}

async function* readIncremental(
  client: pg.Client,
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

  let lastCursor: unknown = undefined;
  let lastPk: unknown[] = [];
  if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
    const data = state.data as { incremental?: IncrementalState };
    if (data.incremental) {
      lastCursor = data.incremental.cursor;
      lastPk = data.incremental.primary_key ?? [];
    }
  }
  if (ctx.logger && lastCursor !== undefined && primaryKey.length === 0) {
    ctx.logger("WARN", `stream ${stream.name}: incremental sync without a primary key may skip rows that share a cursor value at a page boundary`);
  }

  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    let rows: { rows: Record<string, unknown>[] };
    if (lastCursor === undefined) {
      rows = await client.query<Record<string, unknown>>(
        `select ${selectList} from ${table}
         where ${cursorIdent} is not null
         order by ${cursorIdent} asc${pkIdents.length ? `, ${pkIdents.join(", ")} asc` : ""}
         limit $1`,
        [batchSize],
      );
    } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
      const cursorParam = String(lastCursor);
      const tupleLeft = [cursorIdent, ...pkIdents].join(", ");
      const tupleRight = ["$1", ...pkIdents.map((_, index) => `$${index + 2}`)].join(", ");
      const params: unknown[] = [cursorParam, ...lastPk.map(scalarValue)];
      params.push(batchSize);
      rows = await client.query<Record<string, unknown>>(
        `select ${selectList} from ${table}
         where (${tupleLeft}) > (${tupleRight})
           and ${cursorIdent} is not null
         order by ${cursorIdent} asc, ${pkIdents.join(", ")} asc
         limit $${params.length}`,
        params,
      );
    } else {
      rows = await client.query<Record<string, unknown>>(
        `select ${selectList} from ${table}
         where ${cursorIdent} > $1
         order by ${cursorIdent} asc
         limit $2`,
        [String(lastCursor), batchSize],
      );
    }

    if (rows.rows.length === 0) return;
    const records = rows.rows.map((row) => {
      const json = toJsonObject(row);
      return {
        stream: stream.name,
        namespace: stream.namespace,
        data: pickFields(json, stream.selectedFields),
        emittedAt: new Date().toISOString(),
      };
    });
    const lastRow = rows.rows[rows.rows.length - 1]!;
    lastCursor = scalarValue(lastRow[cursor]);
    lastPk = primaryKey.map((field) => scalarValue(lastRow[field]));

    yield {
      records,
      state: { version: 1, data: toJsonValue({ incremental: { cursor: lastCursor, primary_key: lastPk } }) },
    };
    if (rows.rows.length < batchSize) return;
  }
}

async function countRecords(
  config: JsonObject,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
): Promise<number | null> {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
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
      let lastCursor: unknown;
      let lastPk: unknown[] = [];
      if (state?.data && typeof state.data === "object" && !Array.isArray(state.data)) {
        const data = state.data as { incremental?: IncrementalState };
        if (data.incremental) {
          lastCursor = data.incremental.cursor;
          lastPk = data.incremental.primary_key ?? [];
        }
      }
      if (lastCursor === undefined) {
        where = `where ${cursorIdent} is not null`;
      } else if (pkIdents.length > 0 && lastPk.length === pkIdents.length) {
        params.push(String(lastCursor), ...lastPk.map(scalarValue));
        const tupleLeft = [cursorIdent, ...pkIdents].join(", ");
        const tupleRight = ["$1", ...pkIdents.map((_, index) => `$${index + 2}`)].join(", ");
        where = `where (${tupleLeft}) > (${tupleRight}) and ${cursorIdent} is not null`;
      } else {
        params.push(String(lastCursor));
        where = `where ${cursorIdent} > $1`;
      }
    }
    const result = await client.query<{ count: string }>(
      `select count(*)::text as count from ${table} ${where}`,
      params,
    );
    return Number(result.rows[0]?.count ?? 0);
  } finally {
    await client.end();
  }
}

export const sourcePostgres: SourceConnector = {
  spec,
  check,
  discover,
  countRecords,
  read,
};

export { errorMessage };
