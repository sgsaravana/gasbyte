import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { fakeJob, startEnv } from "../helpers/env.ts";
import { createDestination, createSource } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { buildServer } from "../../src/api/server.ts";

let env: TestEnv;
let writer: Client;
let bundle: ConnectionBundle;
let api: FastifyInstance;
const token = "cdc-multi-token";
const auth = { authorization: `Bearer ${token}` };

async function sync() {
  return runSync(
    { db: env.db, secretBox: env.secretBox, batchSize: 100 },
    fakeJob(bundle.connection.id, env.workspace.id),
    new AbortController().signal,
  );
}

describe("Postgres logical CDC with multiple streams", () => {
  beforeAll(async () => {
    env = await startEnv({ logicalReplication: true });
    await env.db.query("create table src.cdc_users (id integer primary key, name text)");
    await env.db.query("create table src.cdc_orders (id integer primary key, user_id integer, total numeric)");
    await env.db.query("alter table src.cdc_users replica identity full");
    await env.db.query("alter table src.cdc_orders replica identity full");
    await env.db.query("insert into src.cdc_users (id, name) values (1, 'one'), (2, 'two')");
    await env.db.query("insert into src.cdc_orders (id, user_id, total) values (10, 1, 5.00), (11, 2, 7.50)");

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-postgres-cdc",
      name: "cdc-multi-source",
      config: {
        url: env.url,
        schemas: ["src"],
        publication: "pub_cdc_multi",
        slot: "slot_cdc_multi",
        idle_ms: 150,
        batch_size: 2,
      },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "cdc-multi-dw",
      config: { url: env.url, schema: "cdc_multi_dest" },
    });
    bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "cdc-multi",
        source: source.id,
        destination: destination.id,
        streams: [
          { namespace: "src", stream: "cdc_users", read: "cdc", write: "append_deduped" },
          { namespace: "src", stream: "cdc_orders", read: "cdc", write: "append_deduped" },
        ],
      },
    );
    writer = new Client({ connectionString: env.url });
    await writer.connect();
    api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  afterAll(async () => {
    await api?.close();
    await writer?.end();
    await env?.stop();
  });

  it("snapshots every selected table in one connection", async () => {
    const result = await sync();
    expect(result.status).toBe("succeeded");

    const users = await env.db.query<{ id: number }>("select id::int as id from cdc_multi_dest.cdc_users order by id");
    expect(users.rows.map((row) => row.id)).toEqual([1, 2]);
    const orders = await env.db.query<{ id: number }>("select id::int as id from cdc_multi_dest.cdc_orders order by id");
    expect(orders.rows.map((row) => row.id)).toEqual([10, 11]);
  }, 60_000);

  it("streams changes for several tables, including one transaction touching both", async () => {
    await writer.query("begin");
    await writer.query("insert into src.cdc_users (id, name) values (3, 'three')");
    await writer.query("update src.cdc_users set name = 'two-updated' where id = 2");
    await writer.query("delete from src.cdc_users where id = 1");
    await writer.query("insert into src.cdc_orders (id, user_id, total) values (12, 3, 9.25)");
    await writer.query("update src.cdc_orders set total = 6.00 where id = 10");
    await writer.query("commit");

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const users = await env.db.query<{ id: number; name: string | null; deleted: boolean }>(
      "select id::int as id, name, _deleted as deleted from cdc_multi_dest.cdc_users order by id",
    );
    expect(users.rows.find((row) => row.id === 2)?.name).toBe("two-updated");
    expect(users.rows.find((row) => row.id === 3)?.name).toBe("three");
    expect(users.rows.find((row) => row.id === 1)?.deleted).toBe(true);

    const orders = await env.db.query<{ id: number; total: string }>(
      "select id::int as id, total::text as total from cdc_multi_dest.cdc_orders order by id",
    );
    expect(Number(orders.rows.find((row) => row.id === 10)?.total)).toBe(6);
    expect(orders.rows.some((row) => row.id === 12)).toBe(true);
  }, 60_000);

  it("allows keeping several selected CDC streams when updating one", async () => {
    const response = await api.inject({
      method: "PATCH",
      url: `/api/connections/${bundle.connection.id}/streams/src/cdc_users`,
      headers: auth,
      payload: { selected: true, read: "cdc", write: "append_deduped" },
    });
    expect(response.statusCode).toBe(200);
  });

  it("adds and snapshots a new table on an existing CDC connection", async () => {
    await env.db.query("create table src.cdc_events (id integer primary key, kind text)");
    await env.db.query("insert into src.cdc_events (id, kind) values (100, 'created'), (101, 'updated')");

    const refresh = await api.inject({
      method: "POST",
      url: `/api/connections/${bundle.connection.id}/discover`,
      headers: auth,
    });
    expect(refresh.statusCode).toBe(200);

    const applied = await api.inject({
      method: "POST",
      url: `/api/connections/${bundle.connection.id}/schema/apply`,
      headers: auth,
      payload: { includeNewStreams: false },
    });
    expect(applied.statusCode).toBe(200);

    const add = await api.inject({
      method: "POST",
      url: `/api/connections/${bundle.connection.id}/streams`,
      headers: auth,
      payload: {
        streams: [{ namespace: "src", stream: "cdc_events", read: "cdc", write: "append_deduped" }],
      },
    });
    expect(add.statusCode).toBe(201);
    expect((await add.json()).added).toEqual(["src.cdc_events"]);

    const result = await sync();
    expect(result.status).toBe("succeeded");

    const events = await env.db.query<{ id: number }>(
      "select id::int as id from cdc_multi_dest.cdc_events order by id",
    );
    expect(events.rows.map((row) => row.id)).toEqual([100, 101]);

    await writer.query("insert into src.cdc_events (id, kind) values (102, 'deleted')");
    const changed = await sync();
    expect(changed.status).toBe("succeeded");
    const after = await env.db.query<{ id: number }>(
      "select id::int as id from cdc_multi_dest.cdc_events order by id",
    );
    expect(after.rows.map((row) => row.id)).toEqual([100, 101, 102]);
  }, 60_000);

  it("snapshots many rows across keyset pages with a composite numeric primary key", async () => {
    await env.db.query(`
      create table src.cdc_big (
        tenant integer not null,
        id numeric(10,2) not null,
        name text,
        primary key (tenant, id)
      )
    `);
    await env.db.query(`
      insert into src.cdc_big (tenant, id, name)
      select 1, g::numeric / 2, 'row-' || g from generate_series(1, 25) g
    `);

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-postgres-cdc",
      name: "cdc-big-source",
      config: {
        url: env.url,
        schemas: ["src"],
        publication: "pub_cdc_big",
        slot: "slot_cdc_big",
        idle_ms: 150,
        batch_size: 3,
      },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "cdc-big-dw",
      config: { url: env.url, schema: "cdc_big_dest" },
    });
    const bigBundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "cdc-big",
        source: source.id,
        destination: destination.id,
        streams: [{ namespace: "src", stream: "cdc_big", read: "cdc", write: "append_deduped" }],
      },
    );

    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 4 },
      fakeJob(bigBundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(25);

    const destinationRows = await env.db.query<{ name: string }>(
      "select name from cdc_big_dest.cdc_big order by tenant, id",
    );
    expect(destinationRows.rows.map((row) => row.name)).toEqual(
      Array.from({ length: 25 }, (_, index) => `row-${index + 1}`),
    );
  }, 60_000);
});
