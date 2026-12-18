import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { addItems, createPgEndpoints, destCount, fakeJob, seedItems, startEnv, tableExists } from "../helpers/env.ts";
import { createConnectionFromSelection, refreshCatalog } from "../../src/runtime/connections.ts";
import { applyPendingSchema } from "../../src/runtime/schema.ts";
import { runSync, type SyncProgress } from "../../src/runtime/engine.ts";
import { createDestination } from "../../src/db/repo.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import type { StreamState } from "../../src/core/types.ts";

let env: TestEnv;
let sourceId: string;

interface Target {
  bundle: ConnectionBundle;
  schema: string;
}

async function connection(
  name: string,
  read: "full_refresh" | "incremental",
  write: "append" | "overwrite" | "append_deduped" | "overwrite_deduped",
  destinationConfig: Record<string, unknown> = {},
  primaryKeys: string[] = ["id"],
): Promise<Target> {
  const schema = `dest_${name.replaceAll("-", "_")}`;
  const destination = await createDestination(env.db, env.workspace.id, {
    connector: "destination-postgres",
    name: `dw-${name}`,
    config: { url: env.url, schema, ...destinationConfig },
  });
  const bundle = await createConnectionFromSelection({ db: env.db, secretBox: env.secretBox }, env.workspace.id, {
    name,
    source: sourceId,
    destination: destination.id,
    streams: [
      {
        stream: "items",
        read,
        write,
        cursor: read === "incremental" ? "updated_at" : null,
        primaryKeys,
      },
    ],
  });
  return { bundle, schema };
}

async function sync(
  target: Target,
  batchSize = 100,
  afterBatch?: (info: { stream: string; records: number; state: StreamState | null }) => Promise<void>,
  onProgress?: (progress: SyncProgress) => void,
) {
  return runSync(
    {
      db: env.db,
      secretBox: env.secretBox,
      batchSize,
      hooks: afterBatch ? { afterBatch } : undefined,
      onProgress,
    },
    fakeJob(target.bundle.connection.id, env.workspace.id),
    new AbortController().signal,
  );
}

async function fullRefreshFailure(
  write: "append" | "overwrite" | "overwrite_deduped",
  label: string,
): Promise<void> {
  const target = await connection(label, "full_refresh", write);
  const initial = await sync(target);
  expect(initial.status).toBe("succeeded");
  const baseline = await destCount(env, "items", target.schema);

  const failRow = await env.db.query<{ id: string }>(
    "select id::text as id from src.items order by src.items.id offset 14 limit 1",
  );
  const failId = Number(failRow.rows[0]?.id);
  await env.db.query(
    `create or replace function ${target.schema}.reject_fail() returns trigger language plpgsql as $$
     begin
       if new.id = ${failId} then
         raise exception 'forced destination failure';
       end if;
       return new;
     end;
     $$`,
  );
  await env.db.query(
    `create trigger reject_fail before insert on ${target.schema}.items
     for each row execute function ${target.schema}.reject_fail()`,
  );
  try {
    const committed = { state: null as StreamState | null };
    const failed = await sync(target, 10, async (info) => {
      committed.state = info.state;
    });
    expect(failed.status).toBe("failed");
    expect(committed.state).not.toBeNull();
    expect(await destCount(env, "items", target.schema)).toBe(write === "append" ? baseline + 10 : 10);
  } finally {
    await env.db.query(`drop trigger if exists reject_fail on ${target.schema}.items`);
    await env.db.query(`drop function if exists ${target.schema}.reject_fail()`);
  }

  const resumed = await sync(target, 10);
  expect(resumed.status).toBe("succeeded");
  const expectedFinal = write === "append" ? baseline * 2 : baseline;
  expect(await destCount(env, "items", target.schema)).toBe(expectedFinal);
  expect(await destCount(env, "items__history", target.schema)).toBe(
    write === "overwrite_deduped" ? expectedFinal : 0,
  );
}

describe("sync engine against real Postgres", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    await seedItems(env, 250, 0);
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("full refresh overwrite truncates and replaces", async () => {
    const target = await connection("full-overwrite", "full_refresh", "overwrite");
    const first = await sync(target);
    expect(first.status).toBe("succeeded");
    expect(first.records).toBe(250);
    expect(await destCount(env, "items", target.schema)).toBe(250);

    const second = await sync(target);
    expect(second.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(250);
  }, 120_000);

  it("uses the connector batch_size when no global override is supplied", async () => {
    const target = await connection("connector-batch", "full_refresh", "overwrite");
    const sizes: number[] = [];
    const result = await runSync(
      {
        db: env.db,
        secretBox: env.secretBox,
        hooks: {
          afterBatch: async (info) => {
            if (info.records > 0) sizes.push(info.records);
          },
        },
      },
      fakeJob(target.bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(250);
    expect(sizes).toEqual([100, 100, 50]);
  }, 120_000);

  it("skips the raw table when write_raw is disabled", async () => {
    const target = await connection("no-raw", "full_refresh", "overwrite", { write_raw: false });
    const result = await sync(target);
    expect(result.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(250);
    expect(await destCount(env, "items__history", target.schema)).toBe(0);
    expect(await tableExists(env, target.schema, "_raw_items")).toBe(false);
  }, 120_000);

  it("crash during overwrite full refresh restarts without holes", async () => {
    const target = await connection("crash-overwrite", "full_refresh", "overwrite");
    let batches = 0;
    const crashed = await sync(target, 100, async () => {
      batches += 1;
      if (batches === 1) throw new Error("simulated crash after checkpoint");
    });
    expect(crashed.status).toBe("failed");
    expect(await destCount(env, "items", target.schema)).toBe(100);

    const resumed = await sync(target);
    expect(resumed.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(250);
    expect(await destCount(env, "items__history", target.schema)).toBe(0);
  }, 120_000);

  it("incremental append_deduped resumes and deduplicates", async () => {
    const target = await connection("incr-deduped", "incremental", "append_deduped");
    const first = await sync(target);
    expect(first.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(250);
    expect(await destCount(env, "items__history", target.schema)).toBe(250);

    const second = await sync(target);
    expect(second.status).toBe("succeeded");
    expect(second.records).toBe(0);
    expect(await destCount(env, "items", target.schema)).toBe(250);

    await addItems(env, 40, 1);
    const third = await sync(target);
    expect(third.status).toBe("succeeded");
    expect(third.records).toBe(40);
    expect(await destCount(env, "items", target.schema)).toBe(290);

    // Force a replay by clearing the checkpoint: deduped table unchanged, history grows.
    await env.db.query("delete from states where connection_id = $1", [target.bundle.connection.id]);
    const replay = await sync(target);
    expect(replay.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(290);
    expect(await destCount(env, "items__history", target.schema)).toBe(580);
  }, 120_000);

  it("crash mid-incremental resumes from the last checkpoint", async () => {
    const target = await connection("crash-incremental", "incremental", "append_deduped");
    await addItems(env, 30, 100);
    let batches = 0;
    const crashed = await sync(target, 10, async () => {
      batches += 1;
      if (batches === 2) throw new Error("simulated crash");
    });
    expect(crashed.status).toBe("failed");
    expect(batches).toBe(2);

    const resumed = await sync(target, 10);
    expect(resumed.status).toBe("succeeded");
    // 320 total rows in the source; no gaps, duplicates collapsed by the merge.
    expect(await destCount(env, "items", target.schema)).toBe(320);
  }, 120_000);

  it("schema refresh propagates an added column", async () => {
    const target = await connection("schema-drift", "incremental", "append_deduped");
    const initial = await sync(target);
    expect(initial.status).toBe("succeeded");

    await env.db.query("alter table src.items add column note text");
    await env.db.query("update src.items set note = 'hello' where id = 1");

    const refreshed = await refreshCatalog(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      target.bundle.connection.id,
    );
    expect(refreshed.status).toBe("pending");
    expect(refreshed.diff.changes.some((change) => change.kind === "field_added" && change.field === "note")).toBe(true);

    const blocked = await sync(target);
    expect(blocked.status).toBe("failed");
    expect(blocked.errorClass).toBe("schema");

    const applied = await applyPendingSchema(
      { db: env.db },
      env.workspace.id,
      target.bundle.connection.id,
      false,
    );
    expect(applied.evaluation.status).toBe("applied");

    await env.db.query(
      `insert into src.items (name, amount, updated_at, note)
       values ('with-note', 9.99, now() + interval '2 hours', 'from-schema-test')`,
    );
    const result = await sync(target);
    expect(result.status).toBe("succeeded");
    const row = await env.db.query(`select note from ${target.schema}.items where note = 'from-schema-test'`);
    expect(row.rows.length).toBe(1);
    expect(await tableExists(env, target.schema, "items")).toBe(true);
  }, 120_000);

  it("streams every batch and records metrics", async () => {
    const target = await connection("batch-metrics", "incremental", "append_deduped");
    const result = await sync(target, 7);
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(321);
    expect(result.batches).toBeGreaterThan(1);
    expect(result.bytes).toBeGreaterThan(0);
  }, 120_000);

  it("does not advance the checkpoint when a destination batch fails", async () => {
    const target = await connection("fail-order", "incremental", "append_deduped");
    const initial = await sync(target);
    expect(initial.status).toBe("succeeded");
    const baseline = await destCount(env, "items", target.schema);
    expect(baseline).toBeGreaterThan(0);

    await env.db.query(
      `create or replace function ${target.schema}.reject_fail() returns trigger language plpgsql as $$
       begin
         if new.name = 'fail-trigger' then
           raise exception 'forced destination failure';
         end if;
         return new;
       end;
       $$`,
    );
    await env.db.query(
      `create trigger reject_fail before insert on ${target.schema}.items
       for each row execute function ${target.schema}.reject_fail()`,
    );
    try {
      await env.db.query(
        `insert into src.items (name, amount, updated_at)
         select case when g = 15 then 'fail-trigger' else 'retry-' || g end,
                g, now() + interval '2 hours' + (g || ' milliseconds')::interval
         from generate_series(1, 20) g`,
      );

      const committed = { state: null as StreamState | null };
      const failed = await sync(target, 10, async (info) => {
        committed.state = info.state;
      });
      expect(failed.status).toBe("failed");
      expect(committed.state).not.toBeNull();
      expect(await destCount(env, "items", target.schema)).toBe(baseline + 10);

      const state = await env.db.query<{ data: unknown }>(
        "select data from states where connection_id = $1 and namespace = 'src' and stream = 'items'",
        [target.bundle.connection.id],
      );
      expect(state.rows[0]?.data).toEqual(committed.state?.data);
    } finally {
      await env.db.query(`drop trigger if exists reject_fail on ${target.schema}.items`);
      await env.db.query(`drop function if exists ${target.schema}.reject_fail()`);
    }

    const resumed = await sync(target, 10);
    expect(resumed.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(baseline + 20);
    expect(await destCount(env, "items__history", target.schema)).toBe(baseline + 20);
  }, 120_000);

  it("runs only the streams selected on the job", async () => {
    const schema = "dest_manual_subset";
    await env.db.query(`
      create table src.other_items (
        id bigint generated always as identity primary key,
        label text not null,
        updated_at timestamptz not null default now()
      )
    `);
    await env.db.query(`
      insert into src.other_items (label, updated_at)
      select 'other-' || g, now() - (g || ' seconds')::interval
      from generate_series(1, 5) g
    `);
    try {
      const destination = await createDestination(env.db, env.workspace.id, {
        connector: "destination-postgres",
        name: "dw-manual-subset",
        config: { url: env.url, schema },
      });
      const bundle = await createConnectionFromSelection(
        { db: env.db, secretBox: env.secretBox },
        env.workspace.id,
        {
          name: "manual-subset",
          source: sourceId,
          destination: destination.id,
          streams: [
            { stream: "items", read: "incremental", write: "append_deduped", cursor: "updated_at" },
            { stream: "other_items", read: "incremental", write: "append_deduped", cursor: "updated_at" },
          ],
        },
      );
      const result = await runSync(
        { db: env.db, secretBox: env.secretBox },
        {
          ...fakeJob(bundle.connection.id, env.workspace.id),
          streams: [{ namespace: "src", stream: "other_items" }],
        },
        new AbortController().signal,
      );
      expect(result.status).toBe("succeeded");
      expect(result.records).toBe(5);
      expect(await destCount(env, "other_items", schema)).toBe(5);
      expect(await tableExists(env, schema, "items")).toBe(false);
    } finally {
      await env.db.query("drop table if exists src.other_items");
    }
  }, 120_000);

  it("keeps the checkpoint at the last committed batch for append full refresh", async () => {
    await fullRefreshFailure("append", "fail-append");
  }, 120_000);

  it("restarts overwrite full refresh after a destination failure", async () => {
    await fullRefreshFailure("overwrite", "fail-overwrite");
  }, 120_000);

  it("restarts overwrite_deduped full refresh after a destination failure", async () => {
    await fullRefreshFailure("overwrite_deduped", "fail-overwrite-deduped");
  }, 120_000);

  it("full refresh checkpoints with the primary-key keyset", async () => {
    const target = await connection("keyset-checkpoint", "full_refresh", "append");
    const seen: StreamState[] = [];
    const crashed = await sync(target, 10, async (info) => {
      if (info.records === 0) return;
      seen.push(info.state!);
      throw new Error("simulated crash after checkpoint");
    });
    expect(crashed.status).toBe("failed");
    const data = seen[0]?.data as {
      full_refresh?: { key?: unknown; pk?: unknown; ctid?: unknown };
    };
    expect(data.full_refresh?.key).toEqual(["10"]);
    expect(data.full_refresh?.pk).toEqual(["id"]);
    expect(data.full_refresh?.ctid).toBeUndefined();

    const total = Number(
      (await env.db.query<{ n: string }>("select count(*)::text as n from src.items")).rows[0]?.n,
    );
    const resumed = await sync(target, 10);
    expect(resumed.status).toBe("succeeded");
    expect(await destCount(env, "items", target.schema)).toBe(total);
  }, 120_000);

  it("full refresh falls back to ctid when the key is not uniquely indexed", async () => {
    const target = await connection("ctid-fallback", "full_refresh", "append", {}, ["name"]);
    const seen: StreamState[] = [];
    const result = await sync(target, 10, async (info) => {
      if (info.records > 0) seen.push(info.state!);
    });
    expect(result.status).toBe("succeeded");
    const data = seen[0]?.data as {
      full_refresh?: { key?: unknown; pk?: unknown; ctid?: unknown };
    };
    expect(typeof data.full_refresh?.ctid).toBe("string");
    expect(data.full_refresh?.key).toBeUndefined();
  }, 120_000);

  it("reconnects the source when Postgres drops the connection between batches", async () => {
    const target = await connection("source-reconnect", "full_refresh", "append");
    const total = Number(
      (await env.db.query<{ n: string }>("select count(*)::text as n from src.items")).rows[0]?.n,
    );
    let terminated = 0;
    let killedOnce = false;
    const result = await runSync(
      {
        db: env.db,
        secretBox: env.secretBox,
        batchSize: 10,
        prefetchBatches: 0,
        hooks: {
          afterBatch: async (info) => {
            if (killedOnce || info.records === 0) return;
            killedOnce = true;
            const killed = await env.db.query<{ n: string }>(
              `with killed as (
                 select pg_terminate_backend(pid) as killed
                 from pg_stat_activity
                 where application_name = 'gasbyte-connector'
                   and pid <> pg_backend_pid()
                   and query ilike '%from "src"."items"%'
               )
               select count(*)::text as n from killed where killed`,
            );
            terminated = Number(killed.rows[0]?.n ?? 0);
          },
        },
      },
      fakeJob(target.bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(terminated).toBeGreaterThan(0);
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(total);
    expect(await destCount(env, "items", target.schema)).toBe(total);
  }, 120_000);

  it("reconnects the destination when Postgres drops the connection between batches", async () => {
    const target = await connection("destination-reconnect", "full_refresh", "append");
    const total = Number(
      (await env.db.query<{ n: string }>("select count(*)::text as n from src.items")).rows[0]?.n,
    );
    let terminated = 0;
    let killedOnce = false;
    const result = await runSync(
      {
        db: env.db,
        secretBox: env.secretBox,
        batchSize: 10,
        prefetchBatches: 0,
        hooks: {
          afterBatch: async (info) => {
            if (killedOnce || info.records === 0) return;
            killedOnce = true;
            const killed = await env.db.query<{ n: string }>(
              `with killed as (
                 select pg_terminate_backend(pid) as killed
                 from pg_stat_activity
                 where application_name = 'gasbyte-connector'
                   and pid <> pg_backend_pid()
                   and query ilike 'commit%'
               )
               select count(*)::text as n from killed where killed`,
            );
            terminated = Number(killed.rows[0]?.n ?? 0);
            // Wait until the terminated backend is gone and the client has read
            // the socket close before the next destination batch starts.
            for (;;) {
              const remaining = await env.db.query<{ n: string }>(
                `select count(*)::text as n from pg_stat_activity
                 where application_name = 'gasbyte-connector'
                   and query ilike 'commit%'`,
              );
              if (Number(remaining.rows[0]?.n ?? 0) === 0) break;
            }
            const { promise, resolve: resume } = Promise.withResolvers<void>();
            setImmediate(resume);
            await promise;
          },
        },
      },
      fakeJob(target.bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(terminated).toBeGreaterThan(0);
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(total);
    expect(await destCount(env, "items", target.schema)).toBe(total);
  }, 120_000);

  it("reports progress against the remaining full-refresh records", async () => {
    const total = Number(
      (await env.db.query<{ n: string }>("select count(*)::text as n from src.items")).rows[0]?.n,
    );
    const target = await connection("progress-resume", "full_refresh", "append");
    const first: SyncProgress[] = [];
    const crashed = await sync(
      target,
      10,
      async () => {
        throw new Error("simulated crash after checkpoint");
      },
      (progress) => first.push(progress),
    );
    expect(crashed.status).toBe("failed");
    expect(first[0]).toEqual({ done: 0, total });
    expect(first.at(-1)).toEqual({ done: 10, total });

    const resumed: SyncProgress[] = [];
    const result = await sync(target, 10, undefined, (progress) => resumed.push(progress));
    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(total - 10);
    expect(resumed[0]).toEqual({ done: 0, total: total - 10 });
    expect(resumed.at(-1)).toEqual({ done: total - 10, total: total - 10 });
    expect(await destCount(env, "items", target.schema)).toBe(total);
  }, 120_000);
});
