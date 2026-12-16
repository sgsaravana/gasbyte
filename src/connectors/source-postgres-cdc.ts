import { createReadStream } from "node:fs";
import { mkdtemp, open as openFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { z } from "zod";
import { LogicalReplicationService, PgoutputPlugin, type Pgoutput } from "pg-logical-replication";
import type pg from "pg";
import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  JsonObject,
  JsonSchema,
  ReadBatch,
  RecordMessage,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { streamKey } from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { toJsonObject } from "../core/json.ts";
import { connectPg, parsePgConnection, pgConnectionSchema, qualified, quoteIdent } from "./postgres/common.ts";
import { connectorTlsOptions } from "./tls.ts";
import { evaluateCdcPreflight } from "./postgres/cdc-preflight.ts";
import { sourcePostgres } from "./source-postgres.ts";

const cdcConfigSchema = pgConnectionSchema.and(
  z.object({
    schemas: z.array(z.string().min(1)).default(["public"]),
    publication: z
      .string()
      .regex(/^[A-Za-z0-9_]+$/)
      .default("gasbyte_pub"),
    slot: z
      .string()
      .regex(/^[A-Za-z0-9_]+$/)
      .default("gasbyte_slot"),
    snapshot: z.boolean().default(true),
    idle_ms: z.number().int().min(50).max(30_000).default(1_000),
    batch_size: z.number().int().min(1).max(10_000).default(1_000),
  }),
);

type CdcConfig = z.infer<typeof cdcConfigSchema>;

const spec: ConnectorSpec = {
  name: "source-postgres-cdc",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Postgres logical replication (pgoutput) with snapshot + streaming CDC",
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
      schemas: { type: "array", items: { type: "string" }, default: ["public"] },
      publication: { type: "string", default: "gasbyte_pub" },
      slot: { type: "string", default: "gasbyte_slot" },
      snapshot: { type: "boolean", default: true },
      idle_ms: { type: "integer", default: 1000 },
      batch_size: { type: "integer", default: 1000 },
    },
    required: [],
  },
  capabilities: { readModes: ["cdc"], cdc: true, transport: ["stdio"] },
};

function parseConfig(config: JsonObject): CdcConfig {
  return cdcConfigSchema.parse(config);
}

function lsnToBigInt(lsn: string): bigint {
  const [high, low] = lsn.split("/");
  return (BigInt(`0x${high ?? "0"}`) << 32n) + BigInt(`0x${low ?? "0"}`);
}

function replicationClientConfig(config: CdcConfig): Record<string, unknown> {
  const ssl = connectorTlsOptions(config);
  if (config.url) return { connectionString: config.url, ...(ssl ? { ssl } : {}) };
  return {
    host: config.host,
    port: config.port,
    database: config.database,
    user: config.user,
    password: config.password,
    ssl,
  };
}

async function ensureSetup(
  client: pg.Client,
  config: CdcConfig,
  streams: ConfiguredStream[],
): Promise<{ createdSlot: boolean }> {
  const publication = await client.query("select 1 from pg_publication where pubname = $1", [config.publication]);
  if (publication.rows.length === 0) {
    await client.query(`create publication ${quoteIdent(config.publication)}`);
  }
  for (const stream of streams) {
    const table = qualified(stream.namespace, stream.name);
    const member = await client.query(
      `select 1 from pg_publication_tables
       where pubname = $1 and schemaname = $2 and tablename = $3`,
      [config.publication, stream.namespace, stream.name],
    );
    if (member.rows.length === 0) {
      await client.query(`alter publication ${quoteIdent(config.publication)} add table ${table}`);
    }
  }

  const slot = await client.query<{ plugin: string | null; slot_type: string }>(
    "select plugin, slot_type from pg_replication_slots where slot_name = $1",
    [config.slot],
  );
  if (slot.rows[0]) {
    if (slot.rows[0].slot_type !== "logical" || slot.rows[0].plugin !== "pgoutput") {
      throw new ConnectorError("config", `slot ${config.slot} exists but is not a pgoutput logical slot`);
    }
    return { createdSlot: false };
  }
  await client.query("select pg_create_logical_replication_slot($1, 'pgoutput')", [config.slot]);
  return { createdSlot: true };
}

export const sourcePostgresCdc: SourceConnector = {
  spec,
  check: async (config) => check(config),
  discover: async (config) => discover(config),
  read: readCdc,
};

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const client = await connectPg(parsed);
  try {
    // pg.Client serializes queued queries itself, but parallel calls on one
    // client are deprecated; run the preflight checks in order.
    const wal = await client.query<{ wal_level: string }>("show wal_level");
    const slots = await client.query<{ max_replication_slots: string }>("show max_replication_slots");
    const senders = await client.query<{ max_wal_senders: string }>("show max_wal_senders");
    const used = await client.query<{ n: number }>("select count(*)::int as n from pg_replication_slots");
    const identity = await client.query<{
      rolreplication: boolean;
      rolsuper: boolean;
      rds_replication: boolean;
    }>(
      `select r.rolreplication, r.rolsuper,
              exists (
                select 1 from pg_roles granted
                where granted.rolname = 'rds_replication'
                  and pg_has_role(current_user, granted.oid, 'MEMBER')
              ) as rds_replication
       from pg_roles r
       where r.rolname = current_user`,
    );
    const recovery = await client.query<{ in_recovery: boolean }>("select pg_is_in_recovery() as in_recovery");
    const retention = await client.query<{ setting: string }>(
      "select setting from pg_settings where name = 'max_slot_wal_keep_size'",
    );
    const slot = await client.query<{
      slot_type: string;
      plugin: string | null;
      active: boolean;
      wal_status: string | null;
    }>("select slot_type, plugin, active, wal_status from pg_replication_slots where slot_name = $1", [parsed.slot]);
    const existing = slot.rows[0];
    return evaluateCdcPreflight({
      walLevel: wal.rows[0]?.wal_level ?? "",
      maxReplicationSlots: Number(slots.rows[0]?.max_replication_slots ?? 0),
      maxWalSenders: Number(senders.rows[0]?.max_wal_senders ?? 0),
      usedReplicationSlots: used.rows[0]?.n ?? 0,
      role: identity.rows[0]
        ? {
            rolreplication: identity.rows[0].rolreplication,
            rolsuper: identity.rows[0].rolsuper,
            rdsReplication: identity.rows[0].rds_replication,
          }
        : null,
      inRecovery: recovery.rows[0]?.in_recovery ?? false,
      maxSlotWalKeepSizeMb: retention.rows[0] ? Number(retention.rows[0].setting) : null,
      configuredSlot: parsed.slot,
      slot: existing
        ? {
            slotType: existing.slot_type,
            plugin: existing.plugin,
            active: existing.active,
            walStatus: existing.wal_status,
          }
        : null,
    });
  } finally {
    await client.end();
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const catalog = await sourcePostgres.discover({ ...config, schemas: parsed.schemas });
  const streams: StreamSchema[] = catalog.streams
    .filter((stream) => stream.isResumable && stream.primaryKey.length > 0)
    .map((stream) => ({
      ...stream,
      supportedReadModes: ["cdc"],
      cursorFields: [],
    }));
  return { streams };
}

async function spoolSnapshotTable(
  client: pg.Client,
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
  const order = pkIdents.join(", ");
  let lastPk: unknown[] | undefined;
  const handle = await openFile(filePath, "w");
  try {
    for (;;) {
      if (ctx.signal.aborted) throw new CancelledError();
      let rows: Record<string, unknown>[];
      if (lastPk === undefined) {
        rows = (
          await client.query<Record<string, unknown>>(
            `select * from ${table} order by ${order} limit $1`,
            [batchSize],
          )
        ).rows;
      } else {
        const placeholders = primaryKey.map((_, index) => `$${index + 1}`).join(", ");
        rows = (
          await client.query<Record<string, unknown>>(
            `select * from ${table}
             where (${pkIdents.join(", ")}) > (${placeholders})
             order by ${order}
             limit $${primaryKey.length + 1}`,
            [...lastPk, batchSize],
          )
        ).rows;
      }
      if (rows.length === 0) break;

      lastPk = primaryKey.map((column) => rows[rows.length - 1]![column]);
      const chunk = rows.map((row) => `${JSON.stringify(toJsonObject(row))}\n`).join("");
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
  snapshotLsn: string,
  slot: string,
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
          stats: { lsn: snapshotLsn, lagSeconds: 0, slot },
        };
        records = [];
      }
    }
    if (records.length > 0) {
      yield {
        stream: { namespace: stream.namespace, name: stream.name },
        records,
        state: null,
        stats: { lsn: snapshotLsn, lagSeconds: 0, slot },
      };
    }
  } finally {
    lines.close();
    input.destroy();
  }
}

async function* readCdc(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  if (streams.length === 0) throw new ConnectorError("config", "CDC requires at least one stream");
  const parsed = parseConfig(config);
  const batchSize = ctx.batchSize ?? parsed.batch_size;
  const storedPhase = (stream: ConfiguredStream): string | undefined => {
    const data = states.get(streamKey(stream.namespace, stream.name))?.data;
    if (!data || typeof data !== "object" || Array.isArray(data)) return undefined;
    return "phase" in data && typeof data.phase === "string" ? data.phase : undefined;
  };

  const client = await connectPg(parsed);
  let spoolDir: string | null = null;
  const spooled: Array<{ stream: ConfiguredStream; file: string }> = [];
  let needsSnapshot: ConfiguredStream[] = [];
  let snapshotLsn = "";
  let targetLsn: string;
  try {
    try {
      const { createdSlot } = await ensureSetup(client, parsed, streams);
      // A newly created slot has no usable position, so every stream starts from a snapshot.
      needsSnapshot = createdSlot ? streams : streams.filter((stream) => storedPhase(stream) !== "stream");
      if (needsSnapshot.length > 0) {
        if (!parsed.snapshot) throw new ConnectorError("config", "no checkpoint and snapshot=false");
        // Capture the WAL position before opening the snapshot. Commits between the
        // LSN and the snapshot are replayed and deduplicated; reading the LSN after
        // the snapshot could skip commits that are not in the snapshot.
        const lsnRow = await client.query<{ lsn: string }>("select pg_current_wal_lsn()::text as lsn");
        snapshotLsn = lsnRow.rows[0]!.lsn;
        spoolDir = await mkdtemp(join(tmpdir(), "gasbyte-pg-cdc-"));
        await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        try {
          for (let index = 0; index < needsSnapshot.length; index++) {
            const stream = needsSnapshot[index]!;
            const file = join(spoolDir, `snapshot-${index}.ndjson`);
            await spoolSnapshotTable(client, stream, batchSize, ctx, file);
            spooled.push({ stream, file });
          }
          await client.query("COMMIT");
        } catch (error) {
          await client.query("ROLLBACK").catch(() => undefined);
          throw error;
        }
        // A single-stream sync can move the slot past its snapshot immediately. With several
        // streams, the slot may still hold changes for streams that are already streaming, so
        // only a slot created for this snapshot is safe to advance.
        if (createdSlot || streams.length === 1) {
          await client.query("select pg_replication_slot_advance($1, $2)", [parsed.slot, snapshotLsn]);
        }
      }

      const current = await client.query<{ lsn: string }>("select pg_current_wal_lsn()::text as lsn");
      targetLsn = current.rows[0]!.lsn;
    } finally {
      await client.end();
    }

    if (needsSnapshot.length > 0) {
      try {
        for (const item of spooled) {
          yield* snapshotBatchesFromSpool(
            item.stream,
            item.file,
            batchSize,
            ctx,
            snapshotLsn,
            parsed.slot,
          );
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
          state: { version: 1, data: { phase: "stream", lsn: snapshotLsn } },
          stats: { lsn: snapshotLsn, lagSeconds: 0, slot: parsed.slot },
        };
      }
    }

    yield* streamChanges(parsed, streams, ctx, targetLsn);
  } finally {
    if (spoolDir) await rm(spoolDir, { recursive: true, force: true });
  }
}

interface QueuedMessage {
  lsn: string;
  message: Pgoutput.Message;
}

const MAX_QUEUED_MESSAGES = 10_000;

async function* streamChanges(
  config: CdcConfig,
  streams: ConfiguredStream[],
  ctx: ConnectorContext,
  targetLsn: string,
): AsyncIterable<ReadBatch> {
  const byKey = new Map(streams.map((stream) => [streamKey(stream.namespace, stream.name), stream]));
  const service = new LogicalReplicationService(replicationClientConfig(config), {
    acknowledge: { auto: false, timeoutSeconds: 0 },
    flowControl: { enabled: true },
  });
  const plugin = new PgoutputPlugin({ protoVersion: 1, publicationNames: [config.publication] });
  const queue: QueuedMessage[] = [];
  const capacityWaiters: Array<() => void> = [];
  let notify: (() => void) | null = null;
  let failure: Error | null = null;
  let started = false;
  let stopped = false;

  const wake = (): void => {
    notify?.();
    notify = null;
  };
  service.on("start", () => {
    started = true;
    wake();
  });
  service.on("data", async (lsn: string, message: Pgoutput.Message) => {
    while (queue.length >= MAX_QUEUED_MESSAGES && !stopped && !ctx.signal.aborted) {
      const { promise, resolve } = Promise.withResolvers<void>();
      capacityWaiters.push(resolve);
      await promise;
    }
    if (stopped || ctx.signal.aborted) return;
    queue.push({ lsn, message });
    wake();
  });
  service.on("error", (error: Error) => {
    failure = error;
    wake();
  });

  const target = lsnToBigInt(targetLsn);
  const startDeadline = Date.now() + 10_000;
  void service.subscribe(plugin, config.slot).catch((error: Error) => {
    failure = error;
    wake();
  });

  const recordsByStream = new Map<string, ReadBatch["records"]>();
  const pendingSchemas = new Map<string, JsonSchema>();
  let lastActivity = Date.now();
  let committedLsn = "";
  let lastLagSeconds = 0;

  const stop = async (): Promise<void> => {
    if (stopped) return;
    stopped = true;
    while (capacityWaiters.length > 0) capacityWaiters.shift()!();
    await service.stop().catch(() => undefined);
  };

  try {
    while (!ctx.signal.aborted) {
      if (queue.length === 0) {
        if (failure) throw failure;
        if (!started && Date.now() > startDeadline) {
          throw new ConnectorError("transient", "logical replication did not start within 10s");
        }
        if (started && Date.now() - lastActivity > config.idle_ms) break;
        const { promise, resolve } = Promise.withResolvers<void>();
        notify = resolve;
        setTimeout(() => {
          if (notify === resolve) {
            notify = null;
            resolve();
          }
        }, 50);
        await promise;
        continue;
      }

      lastActivity = Date.now();
      const { lsn, message } = queue.shift()!;
      capacityWaiters.shift()?.();

      if (message.tag === "relation") {
        const stream = byKey.get(streamKey(message.schema, message.name));
        if (!stream) continue;
        const key = streamKey(stream.namespace, stream.name);
        const currentColumns = Object.keys(stream.jsonSchema.properties ?? {}).sort();
        const incomingColumns = message.columns.map((column) => column.name).sort();
        if (JSON.stringify(currentColumns) !== JSON.stringify(incomingColumns)) {
          const catalog = await discover({ ...config, schemas: [stream.namespace] });
          const refreshed = catalog.streams.find(
            (candidate) => candidate.namespace === stream.namespace && candidate.name === stream.name,
          );
          if (refreshed) pendingSchemas.set(key, refreshed.jsonSchema);
        }
        continue;
      }

      if (message.tag === "insert" || message.tag === "update") {
        const stream = byKey.get(streamKey(message.relation.schema, message.relation.name));
        if (!stream) continue;
        const key = streamKey(stream.namespace, stream.name);
        const records = recordsByStream.get(key) ?? [];
        records.push({
          stream: stream.name,
          namespace: stream.namespace,
          data: toJsonObject(message.new),
          emittedAt: new Date().toISOString(),
          meta: { op: message.tag === "insert" ? "c" : "u", lsn },
        });
        recordsByStream.set(key, records);
        continue;
      }

      if (message.tag === "delete") {
        const stream = byKey.get(streamKey(message.relation.schema, message.relation.name));
        if (!stream) continue;
        const key = streamKey(stream.namespace, stream.name);
        const records = recordsByStream.get(key) ?? [];
        records.push({
          stream: stream.name,
          namespace: stream.namespace,
          data: toJsonObject({ ...(message.key ?? {}), ...(message.old ?? {}) }),
          emittedAt: new Date().toISOString(),
          meta: { op: "d", deleted: true, lsn },
        });
        recordsByStream.set(key, records);
        continue;
      }

      if (message.tag === "commit") {
        const commitLsn = message.commitEndLsn ?? message.commitLsn ?? lsn;
        const commitTime = Number(message.commitTime) / 1_000_000 + 946_684_800;
        const lagSeconds = Math.max(0, Date.now() / 1000 - commitTime);
        const state: StreamState = { version: 1, data: { phase: "stream", lsn: commitLsn } };
        // A transaction can touch several captured tables. Split it into one batch per stream
        // so the engine commits each destination stream and checkpoint independently.
        for (const stream of streams) {
          const key = streamKey(stream.namespace, stream.name);
          const schema = pendingSchemas.get(key);
          if (schema) {
            pendingSchemas.delete(key);
            yield {
              stream: { namespace: stream.namespace, name: stream.name },
              records: [],
              state: null,
              schema,
              stats: { lsn: commitLsn, lagSeconds, slot: config.slot },
            };
          }
        }
        for (const stream of streams) {
          const key = streamKey(stream.namespace, stream.name);
          const records = recordsByStream.get(key);
          if (!records || records.length === 0) continue;
          recordsByStream.delete(key);
          yield {
            stream: { namespace: stream.namespace, name: stream.name },
            records,
            state,
            stats: { lsn: commitLsn, lagSeconds, slot: config.slot },
          };
        }
        // All yields for this commit have been consumed by the engine at this point:
        // the generator only resumes after each yielded batch's destination write and
        // state checkpoint succeed. Confirm the slot position before continuing.
        await service.acknowledge(commitLsn);
        committedLsn = commitLsn;
        lastLagSeconds = lagSeconds;
        if (lsnToBigInt(committedLsn) >= target) {
          await stop();
          break;
        }
      }
    }
    if (ctx.signal.aborted) throw new CancelledError();
    if (committedLsn) {
      // Idle streams otherwise keep their snapshot checkpoint forever; advance every
      // stream's diagnostic state to the last commit this run observed.
      for (const stream of streams) {
        yield {
          stream: { namespace: stream.namespace, name: stream.name },
          records: [],
          state: { version: 1, data: { phase: "stream", lsn: committedLsn } },
          stats: { lsn: committedLsn, lagSeconds: lastLagSeconds, slot: config.slot },
        };
      }
    }
  } finally {
    await stop();
  }
}
