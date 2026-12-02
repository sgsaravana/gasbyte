import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createConnection, type Connection, type RowDataPacket } from "mysql2/promise";
import type { ConfiguredStream, ConnectorContext, RecordMessage } from "../../src/core/types.ts";
import { destinationMysql } from "../../src/connectors/destination-mysql.ts";

const mysqlUrl = process.env.MYSQL_URL;
const database = mysqlUrl ? decodeURIComponent(new URL(mysqlUrl).pathname.slice(1)) : "";
const describeMysql = mysqlUrl ? describe : describe.skip;
const prefix = "gbdst_";
const typedTable = `${prefix}items`;
const rawTable = `_raw_${typedTable}`;
const historyTable = `${typedTable}__history`;
const config = { url: mysqlUrl ?? "", schema: database, prefix, batch_size: 100 };

function stream(overrides: Partial<ConfiguredStream> = {}): ConfiguredStream {
  return {
    name: "items",
    namespace: "src",
    jsonSchema: {
      type: "object",
      properties: {
        id: { type: "integer" },
        name: { type: "string" },
        amount: { type: "number" },
        active: { type: "boolean" },
        payload: { type: "object" },
        updated_at: { type: "string", format: "date-time" },
      },
    },
    primaryKey: [["id"]],
    cursor: "updated_at",
    selectedFields: null,
    isResumable: true,
    syncMode: { read: "incremental", write: "append_deduped" },
    ...overrides,
  };
}

function record(id: number, name: string, at: string, emittedAt = at): RecordMessage {
  return {
    stream: "items",
    namespace: "src",
    emittedAt,
    data: { id, name, amount: id * 1.5, active: true, payload: { id }, updated_at: at },
  };
}

describeMysql("MySQL destination against a real server", () => {
  let client: Connection;
  const ctx: ConnectorContext = {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 100,
  };

  async function count(table: string): Promise<number> {
    const [rows] = await client.query<RowDataPacket[]>(`select count(*) as n from \`${database}\`.\`${table}\``);
    return Number(rows[0]?.n ?? 0);
  }

  beforeAll(async () => {
    client = await createConnection(mysqlUrl!);
    for (const table of [typedTable, rawTable, historyTable]) {
      await client.query(`drop table if exists \`${database}\`.\`${table}\``);
    }
  }, 60_000);

  afterAll(async () => {
    await destinationMysql.finishStream?.(config, stream(), ctx).catch(() => undefined);
    for (const table of [typedTable, rawTable, historyTable]) {
      await client?.query(`drop table if exists \`${database}\`.\`${table}\``).catch(() => undefined);
    }
    await client?.end().catch(() => undefined);
  });

  it("creates typed, raw and history tables and writes deduplicated rows", async () => {
    await destinationMysql.beginStream(config, stream(), ctx);
    await destinationMysql.writeBatch(
      config,
      stream(),
      [
        record(1, "one", "2026-01-01T00:00:00.000Z"),
        record(2, "two", "2026-01-01T00:00:01.000Z"),
        record(3, "three", "2026-01-01T00:00:02.000Z"),
      ],
      ctx,
    );

    expect(await count(typedTable)).toBe(3);
    expect(await count(rawTable)).toBe(3);
    expect(await count(historyTable)).toBe(3);
    const [rows] = await client.query<RowDataPacket[]>(
      `select name, _deleted, date_format(updated_at, '%Y-%m-%d %H:%i:%s') as updated_at
       from \`${database}\`.\`${typedTable}\` where id = 2`,
    );
    expect(rows[0]?.name).toBe("two");
    expect(Number(rows[0]?._deleted)).toBe(0);
    expect(rows[0]?.updated_at).toBe("2026-01-01 00:00:01");
  }, 60_000);

  it("upserts newer rows and ignores older rows for the same key", async () => {
    await destinationMysql.writeBatch(config, stream(), [record(2, "two-new", "2026-01-02T00:00:00.000Z")], ctx);
    expect(await count(typedTable)).toBe(3);
    expect(await count(historyTable)).toBe(4);

    await destinationMysql.writeBatch(config, stream(), [record(2, "two-stale", "2025-12-31T00:00:00.000Z")], ctx);
    const [rows] = await client.query<RowDataPacket[]>(
      `select name from \`${database}\`.\`${typedTable}\` where id = 2`,
    );
    expect(rows[0]?.name).toBe("two-new");
    // History is an append log even when the guarded upsert leaves the typed row untouched.
    expect(await count(historyTable)).toBe(5);
  }, 60_000);

  it("soft deletes with a tombstone and hard deletes when configured", async () => {
    await destinationMysql.writeBatch(
      config,
      stream(),
      [{ ...record(3, "three", "2026-01-03T00:00:00.000Z"), meta: { deleted: true } }],
      ctx,
    );
    const [soft] = await client.query<RowDataPacket[]>(
      `select _deleted from \`${database}\`.\`${typedTable}\` where id = 3`,
    );
    expect(Number(soft[0]?._deleted)).toBe(1);

    const hard = stream({ deleteMode: "hard" });
    await destinationMysql.writeBatch(
      config,
      hard,
      [{ ...record(2, "two-new", "2026-01-04T00:00:00.000Z"), meta: { deleted: true } }],
      ctx,
    );
    expect(await count(typedTable)).toBe(2);
  }, 60_000);

  it("truncates on overwrite and clear", async () => {
    await destinationMysql.beginStream(config, stream({ syncMode: { read: "incremental", write: "overwrite_deduped" } }), ctx);
    expect(await count(typedTable)).toBe(0);
    expect(await count(rawTable)).toBe(0);
    expect(await count(historyTable)).toBe(0);

    await destinationMysql.writeBatch(config, stream(), [record(9, "nine", "2026-01-05T00:00:00.000Z")], ctx);
    expect(await count(typedTable)).toBe(1);

    await destinationMysql.clearStream?.(config, stream(), ctx);
    expect(await count(typedTable)).toBe(0);
    expect(await count(rawTable)).toBe(0);
    expect(await count(historyTable)).toBe(0);
  }, 60_000);
});
