import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { fakeJob, startEnv } from "../helpers/env.ts";
import { createDestination, createSource, updateStreamConfigRow } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import type { EngineDeps } from "../../src/runtime/engine.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { buildServer } from "../../src/api/server.ts";
import { sourcePostgresCdc } from "../../src/connectors/source-postgres-cdc.ts";

let env: TestEnv;
let writer: Client;
let bundle: ConnectionBundle;
let api: FastifyInstance;
const token = "cdc-token";

async function sync(hooks?: EngineDeps["hooks"]) {
  return runSync(
    { db: env.db, secretBox: env.secretBox, batchSize: 100, hooks },
    fakeJob(bundle.connection.id, env.workspace.id),
    new AbortController().signal,
  );
}

async function rows(): Promise<Array<{ id: number; name: string | null; deleted: boolean }>> {
  const result = await env.db.query<{ id: number; name: string | null; deleted: boolean }>(
    `select id::int as id, name, _deleted as deleted from cdc_dest.cdc_users order by id`,
  );
  return result.rows;
}

async function cdcState(): Promise<{ phase: string; lsn: string }> {
  const result = await env.db.query<{ data: { phase: string; lsn: string } }>(
    `select data from states where connection_id = $1 and namespace = 'src' and stream = 'cdc_users'`,
    [bundle.connection.id],
  );
  return result.rows[0]!.data;
}

describe("Postgres logical CDC", () => {
  beforeAll(async () => {
    env = await startEnv({ logicalReplication: true });
    await env.db.query(`
      create table src.cdc_users (
        id integer primary key,
        name text,
        updated_at timestamptz not null default now()
      )
    `);
    await env.db.query("alter table src.cdc_users replica identity full");
    await env.db.query("insert into src.cdc_users (id, name) values (1,'one'),(2,'two'),(3,'three')");

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-postgres-cdc",
      name: "cdc-source",
      config: {
        url: env.url,
        schemas: ["src"],
        publication: "pub_cdc_test",
        slot: "slot_cdc_test",
        idle_ms: 150,
        batch_size: 2,
      },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-postgres",
      name: "cdc-dw",
      config: { url: env.url, schema: "cdc_dest" },
    });
    bundle = await createConnectionFromSelection({ db: env.db, secretBox: env.secretBox }, env.workspace.id, {
      name: "cdc-users",
      source: source.id,
      destination: destination.id,
      streams: [
        {
          namespace: "src",
          stream: "cdc_users",
          read: "cdc",
          write: "append_deduped",
          primaryKeys: ["id"],
        },
      ],
    });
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

  it("preflights logical replication prerequisites", async () => {
    const result = await sourcePostgresCdc.check({
      url: env.url,
      schemas: ["src"],
      publication: "pub_cdc_test",
      slot: "slot_cdc_test",
    });
    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("logical replication available");
  });

  it("accepts RDS rds_replication membership without the REPLICATION attribute", async () => {
    await env.db.query("create role rds_replication nologin");
    await env.db.query("create role rds_user login password 'pw'");
    await env.db.query("grant rds_replication to rds_user");
    const rdsUrl = env.url.replace("postgres://postgres:pw@", "postgres://rds_user:pw@");

    const result = await sourcePostgresCdc.check({
      url: rdsUrl,
      schemas: ["src"],
      publication: "pub_cdc_test",
      slot: "slot_rds_test",
    });

    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("logical replication available");
  });

  it("snapshots the table, then streams inserts, updates and deletes", async () => {
    const snapshot = await sync();
    expect(snapshot.status).toBe("succeeded");
    let current = await rows();
    expect(current.map((row) => row.id)).toEqual([1, 2, 3]);
    expect(current.every((row) => !row.deleted)).toBe(true);

    await writer.query("insert into src.cdc_users (id, name) values (4, 'four')");
    await writer.query("update src.cdc_users set name = 'two-updated' where id = 2");
    await writer.query("delete from src.cdc_users where id = 3");

    const changed = await sync();
    expect(changed.status).toBe("succeeded");
    current = await rows();
    expect(current.map((row) => row.id)).toEqual([1, 2, 3, 4]);
    expect(current.find((row) => row.id === 2)?.name).toBe("two-updated");
    expect(current.find((row) => row.id === 3)?.deleted).toBe(true);
    expect(current.filter((row) => !row.deleted)).toHaveLength(3);
  }, 60_000);

  it("supports hard deletes when configured", async () => {
    await updateStreamConfigRow(env.db, bundle.connection.id, "src", "cdc_users", { deleteMode: "hard" });
    await writer.query("insert into src.cdc_users (id, name) values (5, 'five')");
    await sync();
    await writer.query("delete from src.cdc_users where id = 5");
    const result = await sync();
    expect(result.status).toBe("succeeded");
    expect((await rows()).some((row) => row.id === 5)).toBe(false);
    await updateStreamConfigRow(env.db, bundle.connection.id, "src", "cdc_users", { deleteMode: "soft" });
  }, 60_000);

  it("evolves the destination schema from a relation change", async () => {
    await writer.query("alter table src.cdc_users add column note text");
    await writer.query("insert into src.cdc_users (id, name, note) values (6, 'six', 'hello')");
    const result = await sync();
    expect(result.status).toBe("succeeded");

    const row = await env.db.query<{ note: string | null }>("select note from cdc_dest.cdc_users where id = 6");
    expect(row.rows[0]?.note).toBe("hello");
    const column = await env.db.query(
      `select 1 from information_schema.columns where table_schema = 'cdc_dest' and table_name = 'cdc_users' and column_name = 'note'`,
    );
    expect(column.rows.length).toBe(1);
  }, 60_000);

  it("hashes configured PII fields before they reach the destination", async () => {
    await updateStreamConfigRow(env.db, bundle.connection.id, "src", "cdc_users", {
      hashedFields: ["name"],
    });
    await writer.query("insert into src.cdc_users (id, name, note) values (7, 'secret-value', 'pii')");
    const result = await sync();
    expect(result.status).toBe("succeeded");
    const row = await env.db.query<{ name: string }>("select name from cdc_dest.cdc_users where id = 7");
    expect(row.rows[0]!.name).not.toBe("secret-value");
    expect(row.rows[0]!.name).toMatch(/^[0-9a-f]{64}$/);
  }, 60_000);

  it("records CDC lag and exposes it as a metric", async () => {
    const status = await env.db.query<{ lag_seconds: number }>(
      "select lag_seconds from cdc_status where connection_id = $1",
      [bundle.connection.id],
    );
    expect(status.rows.length).toBe(1);
    expect(Number(status.rows[0]!.lag_seconds)).toBeGreaterThanOrEqual(0);

    const response = await api.inject({
      method: "GET",
      url: "/api/metrics",
      headers: { authorization: `Bearer ${token}` },
    });
    expect(response.statusCode).toBe(200);
    expect(response.body).toContain("gasbyte_cdc_lag_seconds");
    expect(response.body).toContain("src.cdc_users");
  }, 60_000);

  it("refreshes a stream: clears destination, resets state, re-snapshots", async () => {
    const refresh = await api.inject({
      method: "POST",
      url: `/api/connections/${bundle.connection.id}/streams/src/cdc_users/refresh`,
      headers: { authorization: `Bearer ${token}` },
    });
    expect(refresh.statusCode).toBe(200);

    const processed = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
    expect(processed.status).toBe("succeeded");

    const source = await env.db.query<{ n: string }>("select count(*)::text as n from src.cdc_users");
    const destination = await rows();
    expect(destination).toHaveLength(Number(source.rows[0]!.n));
    // Soft-deleted id 3 and hard-deleted id 5 are gone from the source, so they do not come back.
    expect(destination.some((row) => row.id === 3)).toBe(false);
    expect(destination.some((row) => row.id === 7)).toBe(true);
  }, 60_000);

  it("resumes from durable state after an interrupted streaming run", async () => {
    const ready = await sync();
    expect(ready.status).toBe("succeeded");

    const before = await cdcState();
    expect(before.phase).toBe("stream");
    expect(before.lsn).toBeTruthy();

    await writer.query("insert into src.cdc_users (id, name, note) values (101, 'resume-a', 'first')");
    await writer.query("insert into src.cdc_users (id, name, note) values (102, 'resume-b', 'second')");
    await writer.query("update src.cdc_users set note = 'updated' where id = 101");
    await writer.query("delete from src.cdc_users where id = 4");

    let crashed = false;
    const interrupted = await sync({
      afterBatch: async (info) => {
        if (info.records > 0 && !crashed) {
          crashed = true;
          throw new Error("simulated crash after durable batch");
        }
      },
    });
    expect(crashed).toBe(true);
    expect(interrupted.status).toBe("failed");

    // The batch was written and its state committed before the crash hook ran.
    const afterCrash = await cdcState();
    expect(afterCrash.phase).toBe("stream");
    expect(afterCrash.lsn).not.toBe(before.lsn);

    const resumed = await sync();
    expect(resumed.status).toBe("succeeded");

    const current = await rows();
    expect(current.find((row) => row.id === 101)?.deleted).toBe(false);
    expect(current.find((row) => row.id === 102)?.deleted).toBe(false);
    expect(current.find((row) => row.id === 4)?.deleted).toBe(true);

    const notes = await env.db.query<{ id: number; note: string | null }>(
      "select id::int as id, note from cdc_dest.cdc_users where id in (101, 102) order by id",
    );
    expect(notes.rows).toEqual([
      { id: 101, note: "updated" },
      { id: 102, note: "second" },
    ]);

    // Every source row that is still live made it to the destination; none were lost.
    const counts = await env.db.query<{ source: string; destination: string }>(
      `select (select count(*)::text from src.cdc_users) as source,
              (select count(*)::text from cdc_dest.cdc_users where _deleted = false) as destination`,
    );
    expect(Number(counts.rows[0]!.destination)).toBe(Number(counts.rows[0]!.source));
  }, 60_000);

  it("advances the replication slot confirmed flush LSN after committed streaming", async () => {
    const initial = await sync();
    expect(initial.status).toBe("succeeded");
    const slotLsn = async (): Promise<string> => {
      const result = await env.db.query<{ lsn: string }>(
        "select confirmed_flush_lsn::text as lsn from pg_replication_slots where slot_name = 'slot_cdc_test'",
      );
      return result.rows[0]!.lsn;
    };
    const parseLsn = (lsn: string): bigint => {
      const [high, low] = lsn.split("/");
      return (BigInt(`0x${high ?? "0"}`) << 32n) + BigInt(`0x${low ?? "0"}`);
    };
    const before = await slotLsn();
    await writer.query("insert into src.cdc_users (id, name) values (250, 'slot-ack')");
    const streamed = await sync();
    expect(streamed.status).toBe("succeeded");
    const after = await slotLsn();
    expect(parseLsn(after)).toBeGreaterThan(parseLsn(before));
  }, 60_000);
});
