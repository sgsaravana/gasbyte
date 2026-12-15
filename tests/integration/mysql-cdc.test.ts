import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createConnection, type Connection } from "mysql2/promise";
import type { TestEnv } from "../helpers/env.ts";
import { fakeJob, startEnv } from "../helpers/env.ts";
import { createDestination, createSource } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import {
  addStreamsToConnection,
  createConnectionFromSelection,
  refreshCatalog,
} from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { applyPendingSchema } from "../../src/runtime/schema.ts";
import { sourceMysqlCdc } from "../../src/connectors/source-mysql-cdc.ts";

const mysqlUrl = process.env.MYSQL_URL;
const database = mysqlUrl ? new URL(mysqlUrl).pathname.replace(/^\/+/, "") || "gasbyte" : "";
const describeMysql = mysqlUrl ? describe : describe.skip;

const usersTable = "gasbyte_cdc_mysql_users";
const ordersTable = "gasbyte_cdc_mysql_orders";
const eventsTable = "gasbyte_cdc_mysql_events";

let env: TestEnv;
let mysql: Connection;
let bundle: ConnectionBundle;

async function sync() {
  return runSync(
    { db: env.db, secretBox: env.secretBox, batchSize: 100 },
    fakeJob(bundle.connection.id, env.workspace.id),
    new AbortController().signal,
  );
}

async function users(): Promise<Array<{ id: number; name: string | null; deleted: boolean }>> {
  const result = await env.db.query<{ id: number; name: string | null; deleted: boolean }>(
    `select id::int as id, name, _deleted as deleted
     from mysql_cdc_dest.${usersTable}
     order by id`,
  );
  return result.rows;
}

async function notes(): Promise<Array<{ id: number; note: string | null }>> {
  const result = await env.db.query<{ id: number; note: string | null }>(
    `select id::int as id, note
     from mysql_cdc_dest.${usersTable}
     order by id`,
  );
  return result.rows;
}

async function orders(): Promise<Array<{ id: number; total: string; deleted: boolean }>> {
  const result = await env.db.query<{ id: number; total: string; deleted: boolean }>(
    `select id::int as id, total::text as total, _deleted as deleted
     from mysql_cdc_dest.${ordersTable}
     order by id`,
  );
  return result.rows;
}

describeMysql("MySQL binlog CDC", () => {
  beforeAll(async () => {
    env = await startEnv();
    mysql = await createConnection(mysqlUrl!);

    await mysql.query(`drop table if exists \`${usersTable}\``);
    await mysql.query(`drop table if exists \`${ordersTable}\``);
    await mysql.query(`
      create table \`${usersTable}\` (
        id int primary key,
        name varchar(100),
        amount decimal(12,2)
      )
    `);
    await mysql.query(`
      create table \`${ordersTable}\` (
        id int primary key,
        user_id int,
        total decimal(12,2)
      )
    `);
    await mysql.query(`insert into \`${usersTable}\` (id, name, amount) values (1,'one',1.00),(2,'two',2.00)`);
    await mysql.query(`insert into \`${ordersTable}\` (id, user_id, total) values (10,1,5.00)`);

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-mysql-cdc",
      name: "mysql-cdc-source",
      config: {
        url: mysqlUrl!,
        schemas: [database],
        idle_ms: 150,
        batch_size: 2,
      },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "mysql-cdc-dw",
      config: { url: env.url, schema: "mysql_cdc_dest" },
    });
    bundle = await createConnectionFromSelection({ db: env.db, secretBox: env.secretBox }, env.workspace.id, {
      name: "mysql-cdc",
      source: source.id,
      destination: destination.id,
      streams: [
        { namespace: database, stream: usersTable, read: "cdc", write: "append_deduped" },
        { namespace: database, stream: ordersTable, read: "cdc", write: "append_deduped" },
      ],
    });
  }, 120_000);

  afterAll(async () => {
    await mysql?.query(`drop table if exists \`${usersTable}\``).catch(() => undefined);
    await mysql?.query(`drop table if exists \`${ordersTable}\``).catch(() => undefined);
    await mysql?.query(`drop table if exists \`${eventsTable}\``).catch(() => undefined);
    await mysql?.end().catch(() => undefined);
    await env?.stop();
  });

  it("preflights binlog prerequisites", async () => {
    const result = await sourceMysqlCdc.check({ url: mysqlUrl!, schemas: [database] });
    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("binlog CDC available");
  });

  it("snapshots every selected table", async () => {
    const result = await sync();
    expect(result.status).toBe("succeeded");

    expect((await users()).map((row) => row.id)).toEqual([1, 2]);
    expect((await orders()).map((row) => row.id)).toEqual([10]);
  }, 60_000);

  it("streams inserts, updates, and deletes from one transaction", async () => {
    await mysql.query("start transaction");
    await mysql.query(`insert into \`${usersTable}\` (id, name, amount) values (3,'three',3.00)`);
    await mysql.query(`update \`${usersTable}\` set name = 'two-updated' where id = 2`);
    await mysql.query(`delete from \`${usersTable}\` where id = 1`);
    await mysql.query(`insert into \`${ordersTable}\` (id, user_id, total) values (11,3,7.50)`);
    await mysql.query(`update \`${ordersTable}\` set total = 6.00 where id = 10`);
    await mysql.query("commit");

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const currentUsers = await users();
    expect(currentUsers.find((row) => row.id === 2)?.name).toBe("two-updated");
    expect(currentUsers.find((row) => row.id === 3)?.name).toBe("three");
    expect(currentUsers.find((row) => row.id === 1)?.deleted).toBe(true);

    const currentOrders = await orders();
    expect(Number(currentOrders.find((row) => row.id === 10)?.total)).toBe(6);
    expect(currentOrders.some((row) => row.id === 11)).toBe(true);
  }, 60_000);

  it("keeps the final event when a transaction updates one row repeatedly", async () => {
    await mysql.query("start transaction");
    await mysql.query(`update \`${usersTable}\` set name = 'two-v1' where id = 2`);
    await mysql.query(`update \`${usersTable}\` set name = 'two-v2' where id = 2`);
    await mysql.query("commit");

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const current = await users();
    expect(current.find((row) => row.id === 2)?.name).toBe("two-v2");
  }, 60_000);

  it("evolves the destination schema additively from a table map change", async () => {
    await mysql.query(`alter table \`${usersTable}\` add column note varchar(100) null`);
    await mysql.query(`update \`${usersTable}\` set note = 'added' where id = 2`);

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const current = await notes();
    expect(current.find((row) => row.id === 2)?.note).toBe("added");
  }, 60_000);

  it("resumes from a saved binlog checkpoint without re-snapshotting", async () => {
    const before = await env.db.query<{ data: { phase: string } }>(
      `select data from states where connection_id = $1 and namespace = $2 and stream = $3`,
      [bundle.connection.id, database, usersTable],
    );
    expect(before.rows[0]?.data.phase).toBe("stream");

    await mysql.query(`insert into \`${usersTable}\` (id, name, amount, note) values (4,'four',4.00,'resumed')`);
    const result = await sync();
    expect(result.status).toBe("succeeded");

    const current = await notes();
    expect(current.find((row) => row.id === 4)?.note).toBe("resumed");
    expect((await users()).some((row) => row.id === 1)).toBe(true);
  }, 60_000);

  it("resumes from a file/position checkpoint when GTID is unavailable", async () => {
    await env.db.query(
      `update states set data = data - 'gtid' where connection_id = $1 and namespace = $2`,
      [bundle.connection.id, database],
    );
    await mysql.query(`insert into \`${usersTable}\` (id, name, amount, note) values (5,'five',5.00,'filepos')`);

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const current = await notes();
    expect(current.find((row) => row.id === 5)?.note).toBe("filepos");
  }, 60_000);

  it("snapshots a stream added to an existing CDC connection", async () => {
    await mysql.query(`create table \`${eventsTable}\` (id int primary key, kind varchar(50))`);
    await mysql.query(`insert into \`${eventsTable}\` (id, kind) values (100,'created'),(101,'updated')`);

    const deps = { db: env.db, secretBox: env.secretBox };
    await refreshCatalog(deps, env.workspace.id, bundle.connection.id);
    await applyPendingSchema(deps, env.workspace.id, bundle.connection.id, false);
    const added = await addStreamsToConnection(deps, env.workspace.id, bundle.connection.id, [
      { namespace: database, stream: eventsTable, read: "cdc", write: "append_deduped" },
    ]);
    expect(added.added).toEqual([`${database}.${eventsTable}`]);
    bundle = added.bundle;

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const rows = await env.db.query<{ id: number }>(
      `select id::int as id from mysql_cdc_dest.${eventsTable} order by id`,
    );
    expect(rows.rows.map((row) => row.id)).toEqual([100, 101]);

    await mysql.query(`insert into \`${eventsTable}\` (id, kind) values (102,'deleted')`);
    const changed = await sync();
    expect(changed.status).toBe("succeeded");
    const after = await env.db.query<{ id: number }>(
      `select id::int as id from mysql_cdc_dest.${eventsTable} order by id`,
    );
    expect(after.rows.map((row) => row.id)).toEqual([100, 101, 102]);
  }, 60_000);
});
