import { createReadStream } from "node:fs";
import { mkdtemp, open as openFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { z } from "zod";
import ZongJi, {
  GtidSet,
  MariadbGtidPosition,
  type AnyBinlogEvent,
  type DeleteRowsEvent,
  type QueryEvent,
  type RotateEvent,
  type RowsEvent,
  type TableMapEvent,
  type UpdateRowsEvent,
  type WriteRowsEvent,
} from "@vlasky/zongji";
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
  RecordMessage,
  SourceConnector,
  StreamState,
} from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { pickFields, toJsonObject, toJsonValue } from "../core/json.ts";
import { normalizeSchema } from "../core/catalog.ts";
import { streamKey } from "../core/types.ts";
import {
  connectMysql,
  databaseName,
  mysqlCdcConnectionBudget,
  mysqlConnectionOptions,
  mysqlConnectionSchema,
  qualified,
  quoteIdent,
} from "./mysql/common.ts";
import { evaluateMysqlCdcPreflight, type MysqlCdcPreflightInput } from "./mysql/cdc-preflight.ts";
import { sourceMysql } from "./source-mysql.ts";

const cdcConfigSchema = mysqlConnectionSchema.and(
  z.object({
    schemas: z.array(z.string().min(1)).optional(),
    batch_size: z.number().int().min(1).max(10_000).default(1_000),
    server_id: z.number().int().min(1).max(4_294_967_295).optional(),
    idle_ms: z.number().int().min(50).max(30_000).default(1_000),
    snapshot: z.boolean().default(true),
  }),
);

type CdcConfig = z.infer<typeof cdcConfigSchema>;

const spec: ConnectorSpec = {
  name: "source-mysql-cdc",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "MySQL/MariaDB binlog CDC with consistent snapshot + row-based streaming",
  supportLevel: "certified",
  connectionSpecification: {
    type: "object",
    properties: {
      url: { type: "string" },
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
          "Maximum simultaneous MySQL connections for this CDC source's account. CDC holds one replication connection; when the destination uses the same account, Gasbyte combines both budgets, reserves one connection for DDL, and overrides the app's default stream concurrency. Leave it empty to use the default.",
      },
      schemas: { type: "array", items: { type: "string" }, description: "Databases to capture; defaults to the connection database" },
      batch_size: { type: "integer", default: 1000 },
      server_id: { type: "integer", description: "Replication server id; defaults to a random value" },
      idle_ms: { type: "integer", default: 1000 },
      snapshot: { type: "boolean", default: true },
    },
    required: [],
  },
  capabilities: { readModes: ["cdc"], cdc: true, transport: ["stdio"] },
};

function parseConfig(config: JsonObject): CdcConfig {
  if (!config || typeof config !== "object") throw new ConnectorError("config", "configuration is required");
  return cdcConfigSchema.parse(config);
}

function resolveSchemas(config: CdcConfig): string[] {
  if (config.schemas && config.schemas.length > 0) return config.schemas;
  const database = databaseName(config);
  if (!database) throw new ConnectorError("config", "provide schemas or a database in the connection");
  return [database];
}

interface BinlogPosition {
  file: string;
  position: number;
  gtid?: string;
}

/**
 * Read a global server variable without failing the whole preflight when a
 * flavor or version does not expose it.
 */
async function globalValue(client: Connection, name: string): Promise<string | null> {
  if (!/^[A-Za-z0-9_]+$/.test(name)) throw new ConnectorError("platform", "invalid server variable name");
  try {
    const [rows] = await client.query<RowDataPacket[]>(`select @@global.${name} as value`);
    const value = rows[0]?.value;
    return value === undefined || value === null ? null : String(value);
  } catch {
    return null;
  }
}

async function serverVersion(client: Connection): Promise<{ version: string; isMariaDb: boolean }> {
  const [rows] = await client.query<RowDataPacket[]>("select version() as version");
  const version = String(rows[0]?.version ?? "");
  return { version, isMariaDb: /mariadb/i.test(version) };
}

async function preflightInput(client: Connection): Promise<MysqlCdcPreflightInput> {
  const { version, isMariaDb } = await serverVersion(client);
  const logBinValue = await globalValue(client, "log_bin");
  const binlogExpireLogsSeconds = await globalValue(client, "binlog_expire_logs_seconds");
  const expireLogsDays = await globalValue(client, "expire_logs_days");
  const [grantRows] = await client.query<RowDataPacket[]>("show grants");
  const grants = grantRows.map((row) => String(Object.values(row)[0] ?? ""));

  return {
    version,
    isMariaDb,
    logBin: ["1", "ON"].includes((logBinValue ?? "").toUpperCase()),
    binlogFormat: (await globalValue(client, "binlog_format")) ?? "",
    binlogRowImage: (await globalValue(client, "binlog_row_image")) ?? "",
    binlogRowMetadata: await globalValue(client, "binlog_row_metadata"),
    gtidMode: isMariaDb ? null : await globalValue(client, "gtid_mode"),
    transactionCompression: await globalValue(client, "binlog_transaction_compression"),
    rowValueOptions: await globalValue(client, "binlog_row_value_options"),
    binlogExpireLogsSeconds: numberOrNull(binlogExpireLogsSeconds),
    expireLogsDays: numberOrNull(expireLogsDays),
    grants,
  };
}

function numberOrNull(value: string | null): number | null {
  if (value === null || value.trim() === "") return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = await connectMysql(parsed);
  try {
    return evaluateMysqlCdcPreflight(await preflightInput(client));
  } finally {
    await client.end();
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const schemas = resolveSchemas(parsed);
  const catalog = await sourceMysql.discover({ ...config, schemas });
  return {
    streams: catalog.streams
      .filter((stream) => stream.isResumable && stream.primaryKey.length > 0)
      .map((stream) => ({
        ...stream,
        supportedReadModes: ["cdc"],
        cursorFields: [],
      })),
  };
}

function stateCheckpoint(state: StreamState | undefined): BinlogPosition | null {
  if (!state || typeof state.data !== "object" || state.data === null || Array.isArray(state.data)) return null;
  const data = state.data as Record<string, JsonValue>;
  if (data.phase !== "stream") return null;
  const file = data.file;
  const position = data.position;
  if (typeof file !== "string" || file === "" || typeof position !== "number" || !Number.isFinite(position)) {
    return null;
  }
  const gtid = typeof data.gtid === "string" && data.gtid.trim() !== "" ? data.gtid.trim() : undefined;
  return gtid === undefined ? { file, position } : { file, position, gtid };
}

function stateData(position: BinlogPosition): JsonObject {
  const data: JsonObject = { phase: "stream", file: position.file, position: position.position };
  if (position.gtid) data.gtid = position.gtid;
  return data;
}

function cdcStats(position: BinlogPosition, lagSeconds: number): ReadBatch["stats"] {
  return { slot: "binlog", lsn: `${position.file}:${position.position}`, lagSeconds };
}

function fileSequence(file: string): number | null {
  const match = /(\d+)\s*$/.exec(file);
  return match ? Number(match[1]) : null;
}

function comparePositions(left: BinlogPosition, right: BinlogPosition): number {
  const leftSequence = fileSequence(left.file);
  const rightSequence = fileSequence(right.file);
  if (leftSequence !== null && rightSequence !== null && leftSequence !== rightSequence) {
    return leftSequence - rightSequence;
  }
  if (left.file !== right.file) return left.file < right.file ? -1 : 1;
  return left.position - right.position;
}

function atOrPast(current: BinlogPosition, target: BinlogPosition): boolean {
  const currentSequence = fileSequence(current.file);
  const targetSequence = fileSequence(target.file);
  if (currentSequence !== null && targetSequence !== null && currentSequence !== targetSequence) {
    return currentSequence > targetSequence;
  }
  if (current.file !== target.file) return current.file > target.file;
  return current.position >= target.position;
}

type ParsedGtidSet =
  | { kind: "mysql"; sets: Map<string, Array<[number, number]>> }
  | { kind: "mariadb"; sets: Map<string, number> };

function mergeIntervals(intervals: Array<[number, number]>): Array<[number, number]> {
  const sorted = [...intervals].sort((left, right) => left[0] - right[0] || left[1] - right[1]);
  const merged: Array<[number, number]> = [];
  for (const [start, end] of sorted) {
    const last = merged[merged.length - 1];
    if (last && start <= last[1] + 1) {
      if (end > last[1]) last[1] = end;
    } else {
      merged.push([start, end]);
    }
  }
  return merged;
}

function parseGtidSet(value: string): ParsedGtidSet | null {
  const trimmed = value.trim();
  if (trimmed === "") return null;
  const parts = trimmed
    .split(",")
    .map((part) => part.trim())
    .filter((part) => part !== "");
  if (parts.length === 0) return null;

  if (parts.every((part) => /^[0-9]+-[0-9]+-[0-9]+$/.test(part))) {
    const sets = new Map<string, number>();
    for (const part of parts) {
      const [domain, server, sequence] = part.split("-") as [string, string, string];
      const seq = Number(sequence);
      if (!Number.isFinite(seq)) return null;
      const key = `${domain}-${server}`;
      const previous = sets.get(key);
      if (previous === undefined || seq > previous) sets.set(key, seq);
    }
    return { kind: "mariadb", sets };
  }

  const sets = new Map<string, Array<[number, number]>>();
  for (const part of parts) {
    const segments = part.split(":");
    if (segments.length < 2) return null;
    const uuid = segments[0]!;
    const intervals: Array<[number, number]> = [];
    for (let index = 1; index < segments.length; index++) {
      const match = /^([0-9]+)(?:-([0-9]+))?$/.exec(segments[index]!);
      if (!match) return null;
      const start = Number(match[1]);
      const end = match[2] === undefined ? start : Number(match[2]);
      if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return null;
      intervals.push([start, end]);
    }
    sets.set(uuid, mergeIntervals([...(sets.get(uuid) ?? []), ...intervals]));
  }
  return { kind: "mysql", sets };
}

function gtidSetContains(container: ParsedGtidSet, subset: ParsedGtidSet): boolean {
  if (container.kind === "mariadb" && subset.kind === "mariadb") {
    for (const [key, sequence] of subset.sets) {
      const containerSequence = container.sets.get(key);
      if (containerSequence === undefined || containerSequence < sequence) return false;
    }
    return true;
  }
  if (container.kind === "mysql" && subset.kind === "mysql") {
    for (const [uuid, intervals] of subset.sets) {
      const containerIntervals = container.sets.get(uuid);
      if (!containerIntervals) return false;
      for (const [start, end] of intervals) {
        if (!containerIntervals.some(([cStart, cEnd]) => cStart <= start && end <= cEnd)) return false;
      }
    }
    return true;
  }
  return false;
}

/** True when `current` is at or before `checkpoint` in binlog or GTID order. */
function positionAtOrBefore(current: BinlogPosition, checkpoint: BinlogPosition): boolean {
  if (current.gtid && checkpoint.gtid) {
    if (current.gtid === checkpoint.gtid) return true;
    const currentSet = parseGtidSet(current.gtid);
    const checkpointSet = parseGtidSet(checkpoint.gtid);
    if (currentSet && checkpointSet && currentSet.kind === checkpointSet.kind) {
      if (gtidSetContains(checkpointSet, currentSet)) return true;
      if (gtidSetContains(currentSet, checkpointSet)) return false;
    }
  }
  return comparePositions(current, checkpoint) <= 0;
}

/** Whether a checkpoint's GTID position already covers one commit's transaction GTID. */
function checkpointCoversCommit(
  checkpoint: BinlogPosition,
  commitGtid: string | undefined,
): boolean | null {
  if (!commitGtid || !checkpoint.gtid) return null;
  try {
    if (checkpoint.gtid.includes(":")) {
      return GtidSet.parse(checkpoint.gtid).contains(commitGtid);
    }
    return MariadbGtidPosition.parse(checkpoint.gtid).covers(commitGtid);
  } catch {
    return null;
  }
}

async function readServerPosition(client: Connection, gtidEnabled: boolean): Promise<BinlogPosition> {
  let rows: RowDataPacket[];
  try {
    [rows] = await client.query<RowDataPacket[]>("show binary log status");
  } catch {
    try {
      [rows] = await client.query<RowDataPacket[]>("show master status");
    } catch (error) {
      throw new ConnectorError(
        "config",
        "could not read the binary log position; grant REPLICATION CLIENT and verify log_bin is enabled",
        { cause: error },
      );
    }
  }

  const row = rows[0];
  if (!row) {
    throw new ConnectorError("config", "binary logging is not enabled or no binlog position is available");
  }
  const file = String(row.File ?? row.file ?? "");
  const position = Number(row.Position ?? row.position ?? 0);
  if (file === "" || !Number.isFinite(position) || position <= 0) {
    throw new ConnectorError("config", "binary logging is not enabled or no binlog position is available");
  }

  let gtid: string | undefined;
  if (gtidEnabled) {
    const reported = row.Executed_Gtid_Set ?? row.executed_gtid_set ?? row.Gtid ?? row.gtid;
    const reportedText = reported === undefined || reported === null ? "" : String(reported).replace(/\s+/g, "");
    if (reportedText !== "") {
      gtid = reportedText;
    } else {
      // MariaDB exposes the executed position as a variable rather than a
      // SHOW MASTER STATUS column.
      const fallback = (await globalValue(client, "gtid_binlog_pos"))?.replace(/\s+/g, "");
      if (fallback) gtid = fallback;
    }
  }
  return gtid === undefined ? { file, position } : { file, position, gtid };
}

async function serverUsesGtid(client: Connection, isMariaDb: boolean): Promise<boolean> {
  if (isMariaDb) return true;
  return ((await globalValue(client, "gtid_mode")) ?? "").toUpperCase() === "ON";
}

async function sourceServerId(client: Connection): Promise<number | null> {
  const parsed = numberOrNull(await globalValue(client, "server_id"));
  return parsed !== null && parsed >= 0 ? parsed : null;
}

function pickServerId(config: CdcConfig, sourceId: number | null): number {
  if (config.server_id !== undefined) {
    if (sourceId !== null && config.server_id === sourceId) {
      throw new ConnectorError(
        "config",
        `server_id ${config.server_id} belongs to the source server; choose a different replication server id`,
      );
    }
    return config.server_id;
  }
  let id = 1 + Math.floor(Math.random() * 4_000_000_000);
  if (sourceId !== null && id === sourceId) id = (id % 4_000_000_000) + 1;
  return id;
}

function placeholders(count: number): string {
  return Array.from({ length: count }, () => "?").join(", ");
}

async function spoolSnapshotTable(
  client: Connection,
  stream: ConfiguredStream,
  batchSize: number,
  ctx: ConnectorContext,
  filePath: string,
): Promise<void> {
  const primaryKey = stream.primaryKey[0] ?? [];
  if (primaryKey.length === 0) {
    throw new ConnectorError("config", `stream ${stream.name}: CDC requires a primary key`);
  }
  const table = qualified(stream.namespace, stream.name);
  const pkIdents = primaryKey.map(quoteIdent);
  const order = pkIdents.map((column) => `${column} asc`).join(", ");
  let lastPk: unknown[] = [];
  const handle = await openFile(filePath, "w");
  try {
    for (;;) {
      if (ctx.signal.aborted) throw new CancelledError();
      let rows: RowDataPacket[];
      if (lastPk.length === 0) {
        [rows] = await client.query<RowDataPacket[]>(`select * from ${table} order by ${order} limit ?`, [
          batchSize,
        ]);
      } else if (primaryKey.length === 1) {
        [rows] = await client.query<RowDataPacket[]>(
          `select * from ${table} where ${pkIdents[0]} > ? order by ${order} limit ?`,
          [...lastPk, batchSize],
        );
      } else {
        [rows] = await client.query<RowDataPacket[]>(
          `select * from ${table}
           where (${pkIdents.join(", ")}) > (${placeholders(primaryKey.length)})
           order by ${order}
           limit ?`,
          [...lastPk, batchSize],
        );
      }
      if (rows.length === 0) break;

      lastPk = primaryKey.map((field) => rows[rows.length - 1]![field]);
      const chunk = rows
        .map((row) => `${JSON.stringify(pickFields(toJsonObject(row), stream.selectedFields))}\n`)
        .join("");
      const buffer = Buffer.from(chunk, "utf8");
      let offset = 0;
      while (offset < buffer.length) {
        if (ctx.signal.aborted) throw new CancelledError();
        const { bytesWritten } = await handle.write(buffer, offset, buffer.length - offset, null);
        if (bytesWritten <= 0) {
          throw new ConnectorError("platform", `failed to write snapshot spool for ${stream.name}`);
        }
        offset += bytesWritten;
      }
      if (rows.length < batchSize) break;
    }
  } finally {
    await handle.close();
  }
}

async function* snapshotBatchesFromSpool(
  stream: ConfiguredStream,
  filePath: string,
  batchSize: number,
  ctx: ConnectorContext,
  position: BinlogPosition,
): AsyncGenerator<ReadBatch> {
  const input = createReadStream(filePath, { encoding: "utf8" });
  const lines = createInterface({ input, crlfDelay: Infinity });
  let records: RecordMessage[] = [];
  try {
    for await (const line of lines) {
      if (ctx.signal.aborted) throw new CancelledError();
      if (line.trim() === "") continue;
      records.push({
        stream: stream.name,
        namespace: stream.namespace,
        data: toJsonObject(JSON.parse(line)),
        emittedAt: new Date().toISOString(),
        meta: { op: "r", snapshot: true },
      });
      if (records.length >= batchSize) {
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records,
          state: null,
          stats: cdcStats(position, 0),
        };
        records = [];
      }
    }
    if (records.length > 0) {
      yield {
        stream: { namespace: stream.namespace, name: stream.name },
        records,
        state: null,
        stats: cdcStats(position, 0),
      };
    }
  } finally {
    lines.close();
    input.destroy();
  }
}

interface BinlogQueue {
  readonly failure: Error | null;
  readonly isReady: boolean;
  readonly size: number;
  push(event: AnyBinlogEvent): void;
  shift(): AnyBinlogEvent | undefined;
  fail(error: Error): void;
  markReady(): void;
  wait(ms: number): Promise<void>;
}

function createBinlogQueue(): BinlogQueue {
  const items: AnyBinlogEvent[] = [];
  let head = 0;
  let failure: Error | null = null;
  let ready = false;
  let wake: (() => void) | null = null;

  const notify = (): void => {
    wake?.();
    wake = null;
  };

  return {
    get size() {
      return items.length - head;
    },
    get failure() {
      return failure;
    },
    get isReady() {
      return ready;
    },
    push(event) {
      items.push(event);
      notify();
    },
    shift() {
      if (head >= items.length) return undefined;
      const event = items[head++]!;
      // Compact only after a large drained prefix so a long transaction does
      // not turn each event into an O(n) array shift.
      if (head >= 1_024 && head * 2 >= items.length) {
        items.splice(0, head);
        head = 0;
      }
      return event;
    },
    fail(error) {
      failure = error;
      notify();
    },
    markReady() {
      ready = true;
      notify();
    },
    async wait(ms) {
      const { promise, resolve } = Promise.withResolvers<void>();
      wake = resolve;
      const timer = setTimeout(() => {
        if (wake === resolve) wake = null;
        resolve();
      }, ms);
      try {
        await promise;
      } finally {
        clearTimeout(timer);
      }
    },
  };
}

/**
 * A transaction can update the same key repeatedly. Deduplicated destinations
 * cannot apply two upserts with one key in a single statement, so keep only
 * the final event per key, in the order the key first appeared. The final
 * event alone reproduces the committed row state.
 */
function coalesceRecords(records: RecordMessage[], stream: ConfiguredStream): RecordMessage[] {
  const deduped = stream.syncMode.write === "append_deduped" || stream.syncMode.write === "overwrite_deduped";
  const primaryKey = stream.primaryKey[0] ?? [];
  if (!deduped || primaryKey.length === 0) return records;

  const result: RecordMessage[] = [];
  const positions = new Map<string, number>();
  for (const record of records) {
    if (primaryKey.some((field) => record.data[field] === undefined)) {
      result.push(record);
      continue;
    }
    const key = JSON.stringify(primaryKey.map((field) => record.data[field] ?? null));
    const position = positions.get(key);
    if (position === undefined) {
      positions.set(key, result.length);
      result.push(record);
    } else {
      result[position] = record;
    }
  }
  return result;
}

function binlogError(error: unknown): ConnectorError {
  if (error instanceof ConnectorError) return error;
  const value = error as { code?: unknown; errno?: unknown; message?: unknown };
  const code = typeof value.code === "string" ? value.code : undefined;
  const errno = typeof value.errno === "number" ? value.errno : undefined;
  const message = typeof value.message === "string" ? value.message : errorMessage(error);

  if (errno === 1236 || /could not find first log file|purged|binlog.*(?:not found|truncated)/i.test(message)) {
    return new ConnectorError(
      "config",
      "the saved binlog position is no longer available; refresh the stream to re-snapshot",
      { cause: error },
    );
  }
  if (errno === 1045 || code === "ER_ACCESS_DENIED_ERROR" || errno === 1142) {
    return new ConnectorError("config", message, { cause: error });
  }
  if (errno === 1826) {
    return new ConnectorError(
      "config",
      "another consumer is using this replication server_id; set a unique server_id",
      { cause: error },
    );
  }
  if (
    ["ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EPIPE", "EAI_AGAIN", "ENOTFOUND"].includes(code ?? "") ||
    /timeout|connection lost|socket hang up/i.test(message)
  ) {
    return new ConnectorError("transient", message, { cause: error });
  }
  return new ConnectorError("platform", message, { cause: error });
}

async function* streamChanges(
  config: CdcConfig,
  streams: ConfiguredStream[],
  ctx: ConnectorContext,
  start: BinlogPosition,
  target: BinlogPosition,
  sourceId: number | null,
  gtidEnabled: boolean,
  checkpoints: Map<string, BinlogPosition>,
): AsyncGenerator<ReadBatch> {
  const byKey = new Map(streams.map((stream) => [streamKey(stream.namespace, stream.name), stream]));
  const includeSchema: Record<string, string[]> = {};
  for (const stream of streams) {
    (includeSchema[stream.namespace] ??= []).push(stream.name);
  }

  const queue = createBinlogQueue();
  let zongji: ZongJi;
  try {
    zongji = new ZongJi(mysqlConnectionOptions(config));
  } catch (error) {
    throw binlogError(error);
  }
  zongji.on("binlog", (event) => queue.push(event));
  zongji.on("error", (error) => queue.fail(error));
  zongji.on("ready", () => queue.markReady());

  const serverId = pickServerId(config, sourceId);
  try {
    zongji.start({
      serverId,
      includeEvents: [
        "tablemap",
        "writerows",
        "updaterows",
        "deleterows",
        "xid",
        "query",
        "rotate",
        "heartbeat",
      ],
      includeSchema,
      ...(gtidEnabled && start.gtid
        ? { gtidSet: start.gtid }
        : { filename: start.file, position: start.position }),
    });
  } catch (error) {
    try {
      zongji.stop();
    } catch {
      // best effort
    }
    throw binlogError(error);
  }

  const recordsByStream = new Map<string, RecordMessage[]>();
  const pendingSchemas = new Map<string, JsonSchema>();
  const lastTableColumns = new Map<string, string>();
  const durableCheckpoints = new Map(checkpoints);
  let currentFile = start.file;
  let processedGtid: GtidSet | MariadbGtidPosition | null = null;
  if (gtidEnabled && start.gtid) {
    try {
      processedGtid = start.gtid.includes(":")
        ? GtidSet.parse(start.gtid)
        : MariadbGtidPosition.parse(start.gtid);
    } catch {
      processedGtid = null;
    }
  }
  let committed: BinlogPosition | null = null;
  let lastLagSeconds = 0;
  let lastActivity = Date.now();
  let started = false;
  let stopped = false;
  const startDeadline = Date.now() + 10_000;

  const stop = (): void => {
    if (stopped) return;
    stopped = true;
    try {
      zongji.stop();
    } catch {
      // best effort
    }
  };

  const currentPosition = (): BinlogPosition => {
    const file =
      typeof zongji.options.filename === "string" && zongji.options.filename !== ""
        ? zongji.options.filename
        : start.file;
    const position =
      typeof zongji.options.position === "number" ? zongji.options.position : start.position;
    const gtid = zongji.gtidSet && zongji.gtidSet.trim() !== "" ? zongji.gtidSet.trim() : undefined;
    return gtid === undefined ? { file, position } : { file, position, gtid };
  };

  const handleTableMap = async (event: TableMapEvent): Promise<void> => {
    const stream = byKey.get(streamKey(event.schemaName, event.tableName));
    if (!stream) return;
    const key = streamKey(stream.namespace, stream.name);
    const table = event.tableMap[event.tableId];
    const incoming =
      event.columnNames && event.columnNames.length > 0
        ? event.columnNames
        : (table?.columnSchemas.map((column) => column.COLUMN_NAME) ?? []);
    if (incoming.length === 0) return;
    const known = new Set(Object.keys(stream.jsonSchema.properties ?? {}));
    if (!incoming.some((column) => !known.has(column))) return;

    const signature = incoming.join("\u0000");
    if (lastTableColumns.get(key) === signature) return;
    lastTableColumns.set(key, signature);

    const catalog = await sourceMysql.discover({ ...config, schemas: [event.schemaName] });
    const refreshed = catalog.streams.find(
      (candidate) => candidate.namespace === event.schemaName && candidate.name === event.tableName,
    );
    if (!refreshed) return;
    stream.jsonSchema = normalizeSchema(refreshed.jsonSchema);
    pendingSchemas.set(key, stream.jsonSchema);
  };

  const appendRows = (event: RowsEvent, name: "writerows" | "updaterows" | "deleterows"): void => {
    const table = event.tableMap[event.tableId];
    if (!table) return;
    const stream = byKey.get(streamKey(table.parentSchema, table.tableName));
    if (!stream) return;
    const key = streamKey(stream.namespace, stream.name);
    const records = recordsByStream.get(key) ?? [];
    const emittedAt = new Date().toISOString();
    const binlog = `${currentFile}:${event.nextPosition}`;

    const add = (row: Record<string, unknown>, op: "c" | "u" | "d"): void => {
      const data = pickFields(toJsonObject(row), stream.selectedFields);
      records.push({
        stream: stream.name,
        namespace: stream.namespace,
        data,
        emittedAt,
        meta: op === "d" ? { op, deleted: true, binlog } : { op, binlog },
      });
    };

    if (name === "writerows") {
      for (const row of (event as WriteRowsEvent).rows) add(row, "c");
    } else if (name === "updaterows") {
      for (const row of (event as UpdateRowsEvent).rows) add({ ...row.before, ...row.after }, "u");
    } else {
      for (const row of (event as DeleteRowsEvent).rows) add(row, "d");
    }
    recordsByStream.set(key, records);
  };

  try {
    while (!ctx.signal.aborted) {
      if (queue.size === 0) {
        if (queue.failure) throw binlogError(queue.failure);
        if (!started && queue.isReady) {
          started = true;
          lastActivity = Date.now();
        }
        if (!started && Date.now() > startDeadline) {
          throw new ConnectorError("transient", "binlog stream did not start within 10s");
        }
        if (started && Date.now() - lastActivity > config.idle_ms) break;
        await queue.wait(50);
        continue;
      }

      if (queue.failure) throw binlogError(queue.failure);
      const event = queue.shift()!;
      lastActivity = Date.now();
      started = true;
      const name = event.getEventName();

      if (name === "rotate") {
        const binlogName = (event as RotateEvent).binlogName;
        if (typeof binlogName === "string" && binlogName !== "") currentFile = binlogName;
        continue;
      }
      if (name === "tablemap") {
        await handleTableMap(event as TableMapEvent);
        continue;
      }
      if (name === "writerows" || name === "updaterows" || name === "deleterows") {
        appendRows(event as RowsEvent, name);
        continue;
      }

      if (name === "query") {
        const query = (event as QueryEvent).query.trim().replace(/;+$/, "").toUpperCase();
        const rollbackToSavepoint = query.startsWith("ROLLBACK TO");
        if (
          !rollbackToSavepoint &&
          (query === "ROLLBACK" || query.startsWith("ROLLBACK ") || query.startsWith("XA ROLLBACK"))
        ) {
          recordsByStream.clear();
          pendingSchemas.clear();
          continue;
        }
        const isCommit = query === "COMMIT" || query.startsWith("COMMIT ") || query.startsWith("XA COMMIT");
        if (!isCommit) {
          // BEGIN, SAVEPOINT, and DDL carry no row data. MySQL implicitly
          // commits before DDL, so any buffered rows belong to an earlier
          // transaction that already emitted its commit marker.
          continue;
        }
      } else if (name !== "xid") {
        // rotate, heartbeat, gtid, format, and other transaction boundaries
        // carry no row data.
        continue;
      }

      if (processedGtid && event.gtid) {
        try {
          if (processedGtid instanceof GtidSet) {
            processedGtid.add(event.gtid);
          } else {
            const match = /^([0-9]+)-([0-9]+)-([0-9]+)$/.exec(event.gtid);
            if (match) {
              processedGtid.add({
                domainId: Number(match[1]),
                serverId: Number(match[2]),
                seqNo: match[3]!,
              });
            }
          }
        } catch {
          // Keep the last exact GTID set; the file/position below still advances.
        }
      }
      let position: BinlogPosition;
      if (event.nextPosition > 0) {
        const gtid = processedGtid ? processedGtid.toString() : "";
        position =
          gtid === ""
            ? { file: currentFile, position: event.nextPosition }
            : { file: currentFile, position: event.nextPosition, gtid };
      } else {
        position = currentPosition();
      }
      const lagSeconds = Math.max(0, Date.now() / 1000 - event.timestamp / 1000);
      const eligible = new Set<string>();
      for (const stream of streams) {
        const key = streamKey(stream.namespace, stream.name);
        const checkpoint = checkpoints.get(key);
        if (checkpoint) {
          const covered = checkpointCoversCommit(checkpoint, event.gtid);
          if (covered === true || (covered === null && positionAtOrBefore(position, checkpoint))) {
            pendingSchemas.delete(key);
            recordsByStream.delete(key);
            continue;
          }
        }
        eligible.add(key);
      }
      for (const stream of streams) {
        const key = streamKey(stream.namespace, stream.name);
        if (!eligible.has(key)) continue;
        const schema = pendingSchemas.get(key);
        if (!schema) continue;
        pendingSchemas.delete(key);
        checkpoints.set(key, position);
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records: [],
          state: null,
          schema,
          stats: cdcStats(position, lagSeconds),
        };
      }
      for (const stream of streams) {
        const key = streamKey(stream.namespace, stream.name);
        if (!eligible.has(key)) continue;
        const buffered = recordsByStream.get(key);
        if (!buffered || buffered.length === 0) continue;
        recordsByStream.delete(key);
        const records = coalesceRecords(buffered, stream);
        checkpoints.set(key, position);
        durableCheckpoints.set(key, position);
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records,
          state: { version: 1, data: stateData(position) },
          stats: cdcStats(position, lagSeconds),
        };
      }
      committed = position;
      lastLagSeconds = lagSeconds;
      if (atOrPast(position, target)) {
        stop();
        break;
      }
    }

    if (ctx.signal.aborted) throw new CancelledError();
    if (committed) {
      // Advance idle streams to the last commit this run observed, but never
      // move a stream whose durable checkpoint is already ahead of it.
      for (const stream of streams) {
        const key = streamKey(stream.namespace, stream.name);
        const durable = durableCheckpoints.get(key);
        if (durable && positionAtOrBefore(committed, durable)) continue;
        checkpoints.set(key, committed);
        durableCheckpoints.set(key, committed);
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records: [],
          state: { version: 1, data: stateData(committed) },
          stats: cdcStats(committed, lastLagSeconds),
        };
      }
    }
  } finally {
    stop();
  }
}

async function* readCdc(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncGenerator<ReadBatch> {
  if (streams.length === 0) throw new ConnectorError("config", "CDC requires at least one stream");
  const parsed = parseConfig(config);
  const batchSize = ctx.batchSize ?? parsed.batch_size;

  const checkpoints = new Map<string, BinlogPosition>();
  for (const stream of streams) {
    const checkpoint = stateCheckpoint(states.get(streamKey(stream.namespace, stream.name)));
    if (checkpoint) checkpoints.set(streamKey(stream.namespace, stream.name), checkpoint);
  }
  const needsSnapshot = streams.filter(
    (stream) => !checkpoints.has(streamKey(stream.namespace, stream.name)),
  );
  if (needsSnapshot.length > 0 && !parsed.snapshot) {
    throw new ConnectorError("config", "no checkpoint and snapshot=false");
  }

  const client = await connectMysql(parsed);
  let spoolDir: string | null = null;
  const spooled: Array<{ stream: ConfiguredStream; file: string }> = [];
  let snapshotPosition: BinlogPosition | null = null;
  let target: BinlogPosition | null = null;
  let serverId: number | null = null;
  let gtidEnabled = false;
  try {
    try {
      const { isMariaDb } = await serverVersion(client);
      gtidEnabled = await serverUsesGtid(client, isMariaDb);

      if (needsSnapshot.length > 0) {
        // Read the position before opening the snapshot. Changes committed
        // between the two are present in both the snapshot and the replayed
        // binlog; the destination dedupe makes that overlap harmless. The
        // reverse order could miss changes committed in between.
        snapshotPosition = await readServerPosition(client, gtidEnabled);
        spoolDir = await mkdtemp(join(tmpdir(), "gasbyte-mysql-cdc-"));
        await client.query("start transaction with consistent snapshot");
        try {
          for (let index = 0; index < needsSnapshot.length; index++) {
            const stream = needsSnapshot[index]!;
            const file = join(spoolDir, `snapshot-${index}.ndjson`);
            await spoolSnapshotTable(client, stream, batchSize, ctx, file);
            spooled.push({ stream, file });
          }
          await client.query("commit");
        } catch (error) {
          await client.query("rollback").catch(() => undefined);
          throw error;
        }
        for (const stream of needsSnapshot) {
          checkpoints.set(streamKey(stream.namespace, stream.name), snapshotPosition);
        }
      }

      target = await readServerPosition(client, gtidEnabled);
      serverId = await sourceServerId(client);
    } finally {
      await client.end();
    }

    if (needsSnapshot.length > 0 && snapshotPosition) {
      try {
        for (const item of spooled) {
          yield* snapshotBatchesFromSpool(item.stream, item.file, batchSize, ctx, snapshotPosition);
        }
      } finally {
        if (spoolDir) {
          const dir = spoolDir;
          spoolDir = null;
          await rm(dir, { recursive: true, force: true });
        }
      }
      for (const stream of needsSnapshot) {
        if (ctx.signal.aborted) throw new CancelledError();
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records: [],
          state: { version: 1, data: stateData(snapshotPosition) },
          stats: cdcStats(snapshotPosition, 0),
        };
      }
    }

    const start = [...checkpoints.values()].sort(comparePositions)[0] ?? snapshotPosition;
    if (!start || !target) throw new ConnectorError("config", "no checkpoint and snapshot=false");
    yield* streamChanges(
      parsed,
      streams,
      ctx,
      gtidEnabled ? start : { file: start.file, position: start.position },
      target,
      serverId,
      gtidEnabled,
      checkpoints,
    );
  } finally {
    if (spoolDir) await rm(spoolDir, { recursive: true, force: true });
  }
}

export const sourceMysqlCdc: SourceConnector = {
  spec,
  check,
  discover,
  connectionBudget: mysqlCdcConnectionBudget,
  read: readCdc,
};
