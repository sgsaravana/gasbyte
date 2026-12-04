import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createConnection, type Connection } from "mysql2/promise";
import { buildConfiguredStream } from "../../src/core/catalog.ts";
import type { ConfiguredStream, StreamState } from "../../src/core/types.ts";
import { sourceMysql } from "../../src/connectors/source-mysql.ts";

const mysqlUrl = process.env.MYSQL_URL;
const database = mysqlUrl ? new URL(mysqlUrl).pathname.slice(1) : "";
const describeMysql = mysqlUrl ? describe : describe.skip;
const table = "gasbyte_mysql_items";
const noPkTable = "gasbyte_mysql_no_pk";
const compositeTable = "gasbyte_mysql_composite";
const view = "gasbyte_mysql_view";

interface ReadResult {
  records: number;
  ids: number[];
  state: StreamState | null;
}

function connectorConfig(): { url: string; schemas: string[] } {
  return { url: mysqlUrl!, schemas: [database] };
}

async function read(stream: ConfiguredStream, state?: StreamState): Promise<ReadResult> {
  const states = new Map<string, StreamState>();
  if (state) states.set(`${stream.namespace}.${stream.name}`, state);
  let records = 0;
  const ids: number[] = [];
  let lastState: StreamState | null = null;
  for await (const batch of sourceMysql.read(connectorConfig(), [stream], states, {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 100,
  })) {
    records += batch.records.length;
    for (const record of batch.records) ids.push(Number(record.data.id));
    if (batch.state) lastState = batch.state;
  }
  return { records, ids, state: lastState };
}

async function firstBatch(stream: ConfiguredStream): Promise<ReadResult> {
  for await (const batch of sourceMysql.read(connectorConfig(), [stream], new Map(), {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 100,
  })) {
    if (batch.records.length > 0) {
      return {
        records: batch.records.length,
        ids: batch.records.map((record) => Number(record.data.id)),
        state: batch.state,
      };
    }
  }
  throw new Error("source produced no records");
}

describeMysql("MySQL source against a real server", () => {
  let client: Connection;
  let stream: ConfiguredStream;
  let incremental: ConfiguredStream;

  beforeAll(async () => {
    client = await createConnection(mysqlUrl!);
    await client.query(`drop table if exists \`${table}\``);
    await client.query(`
      create table \`${table}\` (
        id bigint primary key,
        name varchar(100) not null,
        amount decimal(12,2),
        updated_at datetime(3) not null
      )
    `);
    const rows = Array.from({ length: 250 }, (_, index) => {
      const id = index + 1;
      return [id, `item-${id}`, id * 1.5, new Date(Date.UTC(2026, 0, 1))];
    });
    await client.query(`insert into \`${table}\` (id, name, amount, updated_at) values ?`, [rows]);

    const catalog = await sourceMysql.discover(connectorConfig());
    const discovered = catalog.streams.find((entry) => entry.name === table);
    expect(discovered).toBeDefined();
    expect(discovered!.primaryKey).toEqual([["id"]]);
    expect(discovered!.cursorFields).toContain("updated_at");
    stream = buildConfiguredStream({
      discovered: discovered!,
      syncMode: { read: "full_refresh", write: "append" },
    });
    incremental = buildConfiguredStream({
      discovered: discovered!,
      syncMode: { read: "incremental", write: "append" },
      cursor: "updated_at",
      primaryKeys: ["id"],
    });
  }, 60_000);

  afterAll(async () => {
    await client?.query(`drop view if exists \`${view}\``).catch(() => undefined);
    for (const name of [table, noPkTable, compositeTable]) {
      await client?.query(`drop table if exists \`${name}\``).catch(() => undefined);
    }
    await client?.end().catch(() => undefined);
  });

  it("checks connectivity and reads a full refresh to completion", async () => {
    expect((await sourceMysql.check({ url: mysqlUrl! })).status).toBe("SUCCEEDED");
    const result = await read(stream);
    expect(result.records).toBe(250);
    expect(new Set(result.ids).size).toBe(250);
    expect(result.state?.data).toEqual({ full_refresh: expect.objectContaining({ done: true }) });
  }, 60_000);

  it("counts records for a full refresh and an incremental checkpoint", async () => {
    const ctx = { signal: new AbortController().signal, logger: () => {}, batchSize: 100 };
    expect(await sourceMysql.countRecords!(connectorConfig(), stream, undefined, ctx)).toBe(250);
    const result = await read(incremental);
    expect(await sourceMysql.countRecords!(connectorConfig(), incremental, result.state!, ctx)).toBe(0);
  }, 60_000);

  it("resumes a keyset full refresh from the last committed key", async () => {
    const first = await firstBatch(stream);
    expect(first.records).toBe(100);
    const rest = await read(stream, first.state!);
    expect(rest.records).toBe(150);
    expect(new Set([...first.ids, ...rest.ids]).size).toBe(250);
  }, 60_000);

  it("resumes an incremental read from cursor state across tied cursors", async () => {
    const first = await read(incremental);
    expect(first.records).toBe(250);
    const rows = Array.from({ length: 40 }, (_, index) => {
      const id = 251 + index;
      return [id, `late-${id}`, id * 2.5, new Date(Date.UTC(2026, 0, 2) + index * 1000)];
    });
    await client.query(`insert into \`${table}\` (id, name, amount, updated_at) values ?`, [rows]);
    const second = await read(incremental, first.state!);
    expect(second.records).toBe(40);
  }, 60_000);

  it("pages a table without a primary key by offset", async () => {
    await client.query(`create table \`${noPkTable}\` (name varchar(100), value int)`);
    const rows = Array.from({ length: 120 }, (_, index) => [`row-${index + 1}`, index + 1]);
    await client.query(`insert into \`${noPkTable}\` (name, value) values ?`, [rows]);
    const catalog = await sourceMysql.discover(connectorConfig());
    const discovered = catalog.streams.find((entry) => entry.name === noPkTable);
    expect(discovered).toBeDefined();
    expect(discovered!.primaryKey).toEqual([]);
    expect(discovered!.isResumable).toBe(false);
    const noPk = buildConfiguredStream({
      discovered: discovered!,
      syncMode: { read: "full_refresh", write: "append" },
    });
    const first = await firstBatch(noPk);
    expect(first.records).toBe(100);
    const rest = await read(noPk, first.state!);
    expect(rest.records).toBe(20);
  }, 60_000);

  it("uses a composite primary key for keyset paging", async () => {
    await client.query(`
      create table \`${compositeTable}\` (
        account_id int not null,
        event_id int not null,
        name varchar(100) not null,
        primary key (account_id, event_id)
      )
    `);
    const rows = Array.from({ length: 120 }, (_, index) => [1, index + 1, `event-${index + 1}`]);
    await client.query(`insert into \`${compositeTable}\` (account_id, event_id, name) values ?`, [rows]);
    const catalog = await sourceMysql.discover(connectorConfig());
    const discovered = catalog.streams.find((entry) => entry.name === compositeTable);
    expect(discovered).toBeDefined();
    expect(discovered!.primaryKey).toEqual([["account_id", "event_id"]]);
    const composite = buildConfiguredStream({
      discovered: discovered!,
      syncMode: { read: "full_refresh", write: "append" },
    });
    const first = await firstBatch(composite);
    expect(first.records).toBe(100);
    const rest = await read(composite, first.state!);
    expect(rest.records).toBe(20);
  }, 60_000);

  it("discovers and reads views through offset paging", async () => {
    await client.query(`create view \`${view}\` as select id, name from \`${table}\` where id <= 50`);
    const catalog = await sourceMysql.discover(connectorConfig());
    const discovered = catalog.streams.find((entry) => entry.name === view);
    expect(discovered).toBeDefined();
    expect(discovered!.primaryKey).toEqual([]);
    expect(discovered!.isResumable).toBe(false);
    const viewStream = buildConfiguredStream({
      discovered: discovered!,
      syncMode: { read: "full_refresh", write: "append" },
    });
    const result = await read(viewStream);
    expect(result.records).toBe(50);
  }, 60_000);
});
