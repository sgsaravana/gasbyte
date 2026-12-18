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
  PgQuerySession,
  type PgQueryable,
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
  /** Ordered primary-key values of the last emitted row for an indexed full refresh. */
  key?: JsonValue[];
  /** Columns `key` belongs to, so a changed key configuration does not resume at the wrong position. */
  pk?: string[];
  done?: boolean;
}

interface IncrementalState {
  cursor: unknown;
  primary_key?: unknown[];
}

/** The in-progress full-refresh position, or null when the next run starts over. */
function fullRefreshCheckpoint(state: StreamState | undefined): FullRefreshState | null {
  if (!state?.data || typeof state.data !== "object" || Array.isArray(state.data)) return null;
  const data = state.data as { full_refresh?: FullRefreshState };
  const checkpoint = data.full_refresh;
  if (!checkpoint || checkpoint.done) return null;
  return checkpoint;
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
      ssl_ca: {
        type: "string",
        format: "multiline",
        title: "SSL CA certificate",
        description:
          "PEM-encoded CA certificate used to verify the database server certificate. Setting it enables SSL verification with that CA.",
      },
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
  const session = new PgQuerySession(parsed, { signal: ctx.signal });
  try {
    for (const stream of streams) {
      if (ctx.signal.aborted) throw new CancelledError();
      const state = states.get(streamKey(stream.namespace, stream.name));
      yield* readStream(session, parsed, stream, state, ctx);
    }
  } finally {
    await session.close();
  }
}

async function* readStream(
  client: PgQueryable,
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

/**
 * A full refresh can page by primary key only when a unique, ascending btree index
 * covers exactly those NOT NULL columns. Then `(pk) > (last)` is a total order the
 * index can seek, instead of re-sorting the remaining table for every page.
 */
async function hasUniqueIndex(
  client: PgQueryable,
  stream: ConfiguredStream,
  columns: string[],
): Promise<boolean> {
  const result = await client.query(
    `select 1
     from pg_index i
     join pg_class t on t.oid = i.indrelid
     join pg_class ic on ic.oid = i.indexrelid
     join pg_am am on am.oid = ic.relam
     join pg_namespace n on n.oid = t.relnamespace
     where n.nspname = $1
       and t.relname = $2
       and am.amname = 'btree'
       and i.indisunique
       and i.indisvalid
       and i.indisready
       and i.indpred is null
       and i.indexprs is null
       and i.indnkeyatts = $3
       and not exists (
         select 1
         from unnest(i.indoption::int2[]) with ordinality as o(opt, ord)
         where o.ord <= i.indnkeyatts and o.opt <> 0
       )
       and not exists (
         select 1
         from unnest(i.indkey::int2[]) with ordinality as u(attnum, ord)
         join pg_attribute a on a.attrelid = i.indrelid and a.attnum = u.attnum
         where u.ord <= i.indnkeyatts and not a.attnotnull
       )
       and (
         select array_agg(a.attname::text order by u.ord)
         from unnest(i.indkey::int2[]) with ordinality as u(attnum, ord)
         join pg_attribute a on a.attrelid = i.indrelid and a.attnum = u.attnum
         where u.ord <= i.indnkeyatts
       ) = $4::text[]
     limit 1`,
    [stream.namespace, stream.name, columns.length, columns],
  );
  return result.rows.length > 0;
}

async function* readFullRefresh(
  client: PgQueryable,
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

  const schemaProps = stream.jsonSchema.properties ?? {};
  const configuredKey = stream.primaryKey[0] ?? [];
  const keyColumns = configuredKey.filter((field) => schemaProps[field] !== undefined);

  const storedKey = Array.isArray(fullState.key) ? fullState.key : undefined;
  const resumableKey =
    storedKey !== undefined &&
    storedKey.length === keyColumns.length &&
    Array.isArray(fullState.pk) &&
    fullState.pk.length === keyColumns.length &&
    fullState.pk.every((name, index) => name === keyColumns[index]);

  let mode: "keyset" | "ctid" | "offset";
  if (fullState.ctid !== undefined && stream.isResumable) {
    // Continue an interrupted ctid refresh instead of rewinding it; the next fresh
    // refresh switches to the key.
    mode = "ctid";
  } else if (fullState.offset !== undefined && !stream.isResumable) {
    mode = "offset";
  } else if (resumableKey) {
    // The checkpoint is already a total order; finish it even if its index was dropped.
    mode = "keyset";
  } else if (
    keyColumns.length === configuredKey.length &&
    keyColumns.length > 0 &&
    (await hasUniqueIndex(client, stream, keyColumns))
  ) {
    mode = "keyset";
  } else if (stream.isResumable) {
    mode = "ctid";
  } else {
    mode = "offset";
  }

  let key: JsonValue[] | undefined;
  if (mode === "keyset") {
    if (storedKey !== undefined && resumableKey) {
      key = storedKey;
    } else if (storedKey !== undefined) {
      ctx.logger(
        "WARN",
        `stream ${stream.name}: full-refresh checkpoint does not match primary key (${keyColumns.join(", ")}); restarting`,
      );
    }
  }

  let ctid = fullState.ctid ?? "(0,0)";
  let offset = fullState.offset ?? 0;
  let first = mode === "ctid" ? fullState.ctid === undefined : key === undefined;

  for (;;) {
    if (ctx.signal.aborted) throw new CancelledError();
    let rows: { rows: Record<string, unknown>[] };
    if (mode === "keyset") {
      const pkIdents = keyColumns.map(quoteIdent).join(", ");
      if (key === undefined) {
        rows = await client.query<Record<string, unknown>>(
          `select ${selectList} from ${table} order by ${pkIdents} limit $1`,
          [batchSize],
        );
      } else {
        const placeholders = keyColumns.map((_, index) => `$${index + 1}`).join(", ");
        rows = await client.query<Record<string, unknown>>(
          `select ${selectList} from ${table}
           where (${pkIdents}) > (${placeholders})
           order by ${pkIdents}
           limit $${keyColumns.length + 1}`,
          [...key, batchSize],
        );
      }
    } else if (mode === "ctid") {
      rows = await client.query<Record<string, unknown>>(
        `select ctid::text as "__ctid", ${selectList} from ${table}
         where ctid ${first ? ">=" : ">"} $1::tid
         order by ctid
         limit $2`,
        [ctid, batchSize],
      );
    } else {
      rows = await client.query<Record<string, unknown>>(
        `select ${selectList} from ${table} order by 1 limit $1 offset $2`,
        [batchSize, offset],
      );
    }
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
    if (mode === "keyset") {
      const lastRow = rows.rows[rows.rows.length - 1]!;
      key = keyColumns.map((field) => toJsonValue(scalarValue(lastRow[field])));
      fullState = { key, pk: keyColumns };
    } else if (mode === "ctid") {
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
  client: PgQueryable,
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
    } else {
      const checkpoint = fullRefreshCheckpoint(state);
      if (checkpoint) {
        const primaryKey = stream.primaryKey[0] ?? [];
        const schemaProps = stream.jsonSchema.properties ?? {};
        const keyColumns = primaryKey.filter((field) => schemaProps[field] !== undefined);
        if (checkpoint.ctid !== undefined && stream.isResumable) {
          where = "where ctid > $1::tid";
          params.push(checkpoint.ctid);
        } else if (
          Array.isArray(checkpoint.key) &&
          Array.isArray(checkpoint.pk) &&
          keyColumns.length > 0 &&
          keyColumns.length === primaryKey.length &&
          checkpoint.pk.length === keyColumns.length &&
          checkpoint.pk.every((name, index) => name === keyColumns[index]) &&
          checkpoint.key.length === keyColumns.length
        ) {
          const idents = keyColumns.map(quoteIdent).join(", ");
          const placeholders = keyColumns.map((_, index) => `$${index + 1}`).join(", ");
          where = `where (${idents}) > (${placeholders})`;
          params.push(...checkpoint.key);
        } else if (checkpoint.offset !== undefined && !stream.isResumable) {
          const result = await client.query<{ count: string }>(
            `select greatest(count(*)::bigint - $1::bigint, 0)::text as count from ${table}`,
            [checkpoint.offset],
          );
          return Number(result.rows[0]?.count ?? 0);
        }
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
