import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { startEnv } from "../helpers/env.ts";
import type { ConfiguredStream, ConnectorContext, JsonObject, RecordMessage } from "../../src/core/types.ts";
import { CancelledError } from "../../src/core/errors.ts";
import { destinationPostgres } from "../../src/connectors/destination-postgres.ts";

let env: TestEnv;
const schema = "p1_dest";

function config(overrides: JsonObject = {}): JsonObject {
  return { url: env.url, schema, ...overrides };
}

function context(): ConnectorContext {
  return { signal: new AbortController().signal, logger: () => {}, batchSize: 2 };
}

function makeStream(name: string, overrides: Partial<ConfiguredStream> = {}): ConfiguredStream {
  return {
    name,
    namespace: "src",
    jsonSchema: {
      type: "object",
      properties: { id: { type: "integer" }, name: { type: "string" } },
    },
    primaryKey: [["id"]],
    cursor: null,
    selectedFields: null,
    isResumable: true,
    deleteMode: "soft",
    syncMode: { read: "full_refresh", write: "overwrite" },
    ...overrides,
  };
}

function record(
  stream: ConfiguredStream,
  emittedAt: string,
  data: JsonObject,
  deleted = false,
): RecordMessage {
  return {
    stream: stream.name,
    namespace: stream.namespace,
    emittedAt,
    data,
    ...(deleted ? { meta: { deleted: true } } : {}),
  };
}

async function count(table: string): Promise<number> {
  const result = await env.db.query<{ n: string }>(`select count(*)::text as n from "${schema}"."${table}"`);
  return Number(result.rows[0]?.n ?? 0);
}

describe("P1 Postgres destination safety", () => {
  beforeAll(async () => {
    env = await startEnv();
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("adds columns on schema evolution without truncating overwrite data unless reset is requested", async () => {
    const cfg = config();
    const ctx = context();
    const base = makeStream("reset_events");
    await destinationPostgres.beginStream(cfg, base, ctx);
    await destinationPostgres.writeBatch(
      cfg,
      base,
      [record(base, "2026-01-01T00:00:00Z", { id: 1, name: "one" })],
      ctx,
    );
    expect(await count("reset_events")).toBe(1);

    const evolved = makeStream("reset_events");
    evolved.jsonSchema = {
      ...base.jsonSchema,
      properties: { ...base.jsonSchema.properties, extra: { type: "string" } },
    };
    await destinationPostgres.beginStream(cfg, evolved, ctx, { reset: false });
    const columns = await env.db.query(
      `select column_name from information_schema.columns
       where table_schema = $1 and table_name = 'reset_events' and column_name = 'extra'`,
      [schema],
    );
    expect(columns.rows).toHaveLength(1);
    expect(await count("reset_events")).toBe(1);
    const row = await env.db.query<{ name: string }>(
      `select name from "${schema}"."reset_events" where id = 1`,
    );
    expect(row.rows[0]?.name).toBe("one");

    await destinationPostgres.beginStream(cfg, evolved, ctx, { reset: true });
    expect(await count("reset_events")).toBe(0);
    await destinationPostgres.finishStream?.(cfg, evolved, ctx);
  }, 120_000);

  it("soft-deletes in append mode without a unique index for both write paths", async () => {
    for (const setBased of [true, false]) {
      const label = setBased ? "set" : "legacy";
      const cfg = config({ set_based_writes: setBased });
      const ctx = context();
      const stream = makeStream(`append_soft_${label}`, {
        syncMode: { read: "full_refresh", write: "append" },
        deleteMode: "soft",
      });
      await destinationPostgres.beginStream(cfg, stream, ctx);
      await destinationPostgres.writeBatch(
        cfg,
        stream,
        [record(stream, "2026-01-01T00:00:00Z", { id: 1, name: "one" })],
        ctx,
      );
      await destinationPostgres.writeBatch(
        cfg,
        stream,
        [record(stream, "2026-01-02T00:00:00Z", { id: 1 }, true)],
        ctx,
      );

      const rows = await env.db.query<{ deleted: boolean }>(
        `select _deleted as deleted from "${schema}"."${stream.name}" where id = 1 order by _deleted`,
      );
      expect(rows.rows).toHaveLength(2);
      expect(rows.rows.map((entry) => entry.deleted)).toEqual([false, true]);
      await destinationPostgres.finishStream?.(cfg, stream, ctx);
    }
  }, 120_000);

  it("updates the existing row on soft delete in dedupe mode for both write paths", async () => {
    for (const setBased of [true, false]) {
      const label = setBased ? "set" : "legacy";
      const cfg = config({ set_based_writes: setBased });
      const ctx = context();
      const stream = makeStream(`dedupe_soft_${label}`, {
        syncMode: { read: "full_refresh", write: "append_deduped" },
        deleteMode: "soft",
      });
      await destinationPostgres.beginStream(cfg, stream, ctx);
      await destinationPostgres.writeBatch(
        cfg,
        stream,
        [record(stream, "2026-01-01T00:00:00Z", { id: 1, name: "one" })],
        ctx,
      );
      await destinationPostgres.writeBatch(
        cfg,
        stream,
        [record(stream, "2026-01-02T00:00:00Z", { id: 1 }, true)],
        ctx,
      );

      expect(await count(stream.name)).toBe(1);
      const rows = await env.db.query<{ deleted: boolean }>(
        `select _deleted as deleted from "${schema}"."${stream.name}" where id = 1`,
      );
      expect(rows.rows).toEqual([{ deleted: true }]);
      await destinationPostgres.finishStream?.(cfg, stream, ctx);
    }
  }, 120_000);

  it("keeps hard and ignore delete modes unchanged in append mode", async () => {
    for (const setBased of [true, false]) {
      const label = setBased ? "set" : "legacy";
      const cfg = config({ set_based_writes: setBased });
      const ctx = context();

      const hard = makeStream(`append_hard_${label}`, {
        syncMode: { read: "full_refresh", write: "append" },
        deleteMode: "hard",
      });
      await destinationPostgres.beginStream(cfg, hard, ctx);
      await destinationPostgres.writeBatch(
        cfg,
        hard,
        [record(hard, "2026-01-01T00:00:00Z", { id: 1, name: "one" })],
        ctx,
      );
      await destinationPostgres.writeBatch(
        cfg,
        hard,
        [record(hard, "2026-01-02T00:00:00Z", { id: 1 }, true)],
        ctx,
      );
      expect(await count(hard.name)).toBe(0);
      await destinationPostgres.finishStream?.(cfg, hard, ctx);

      const ignore = makeStream(`append_ignore_${label}`, {
        syncMode: { read: "full_refresh", write: "append" },
        deleteMode: "ignore",
      });
      await destinationPostgres.beginStream(cfg, ignore, ctx);
      await destinationPostgres.writeBatch(
        cfg,
        ignore,
        [record(ignore, "2026-01-01T00:00:00Z", { id: 1, name: "one" })],
        ctx,
      );
      await destinationPostgres.writeBatch(
        cfg,
        ignore,
        [record(ignore, "2026-01-02T00:00:00Z", { id: 1 }, true)],
        ctx,
      );
      expect(await count(ignore.name)).toBe(1);
      const rows = await env.db.query<{ deleted: boolean }>(
        `select _deleted as deleted from "${schema}"."${ignore.name}" where id = 1`,
      );
      expect(rows.rows).toEqual([{ deleted: false }]);
      await destinationPostgres.finishStream?.(cfg, ignore, ctx);
    }
  }, 120_000);

  it("does not create tables when beginStream is already cancelled", async () => {
    const controller = new AbortController();
    controller.abort();
    const ctx: ConnectorContext = { signal: controller.signal, logger: () => {} };
    const stream = makeStream("cancelled_events");
    let caught: unknown;
    try {
      await destinationPostgres.beginStream(config(), stream, ctx);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(CancelledError);
    const tables = await env.db.query(
      `select 1 from information_schema.tables where table_schema = $1 and table_name = 'cancelled_events'`,
      [schema],
    );
    expect(tables.rows).toHaveLength(0);
  }, 120_000);
});
