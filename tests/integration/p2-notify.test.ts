import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import {
  claimJob,
  enqueueJob,
  heartbeat,
  heartbeatStatus,
  reapExpiredLeases,
  requestCancel,
  scheduleRetry,
} from "../../src/db/queue.ts";
import { createTrigger, emitEvent, replayDelivery } from "../../src/db/event-repo.ts";
import { NOTIFY_CHANNELS, notify } from "../../src/db/notify.ts";
import { NotificationHub } from "../../src/runtime/notification-hub.ts";
import { runWorker } from "../../src/runtime/worker.ts";

let env: TestEnv;
let connectionA: string;
let connectionB: string;

async function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  const timeout = Promise.withResolvers<never>();
  const timer = setTimeout(() => timeout.reject(new Error(`timed out waiting for ${label}`)), ms);
  try {
    return await Promise.race([promise, timeout.promise]);
  } finally {
    clearTimeout(timer);
  }
}

async function waitFor(check: () => Promise<boolean>, timeoutMs = 5_000): Promise<void> {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (await check()) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, 25);
    await promise;
  }
  throw new Error("timed out waiting for condition");
}

async function withHub<T>(fn: (hub: NotificationHub) => Promise<T>): Promise<T> {
  const hub = new NotificationHub(env.db);
  try {
    await hub.ready();
    return await fn(hub);
  } finally {
    await hub.close();
  }
}

describe("worker notifications and queue contention", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    const first = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "notify-a",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [
          {
            stream: "items",
            read: "full_refresh",
            write: "append",
            primaryKeys: ["id"],
          },
        ],
      },
    );
    connectionA = first.connection.id;
    const second = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "notify-b",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [
          {
            stream: "items",
            read: "full_refresh",
            write: "append",
            primaryKeys: ["id"],
          },
        ],
      },
    );
    connectionB = second.connection.id;
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from event_deliveries");
    await env.db.query("delete from alert_channels");
    await env.db.query("delete from event_log");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await env?.stop();
  });

  it("NotificationHub tracks snapshots, listeners, timeouts and close", async () => {
    await withHub(async (hub) => {
      const before = hub.snapshot(NOTIFY_CHANNELS.jobs);
      await notify(env.db, NOTIFY_CHANNELS.jobs);
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.jobs, before, 1_000),
        1_500,
        "snapshot wakeup",
      );
      expect(hub.snapshot(NOTIFY_CHANNELS.jobs)).toBeGreaterThan(before);

      const seen: string[] = [];
      const off = hub.on(NOTIFY_CHANNELS.cancel, (payload) => seen.push(payload));
      await notify(env.db, NOTIFY_CHANNELS.cancel, "job-42");
      await waitFor(async () => seen.includes("job-42"), 1_000);
      off();
      const count = seen.length;
      const beforeUnsubscribed = hub.snapshot(NOTIFY_CHANNELS.cancel);
      await notify(env.db, NOTIFY_CHANNELS.cancel, "job-43");
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.cancel, beforeUnsubscribed, 1_000),
        1_500,
        "unsubscribed notification delivery",
      );
      expect(seen.length).toBe(count);

      // Real timer behavior is the contract under test: waitForChange must time out.
      const idle = hub.snapshot(NOTIFY_CHANNELS.events);
      const started = Date.now();
      await hub.waitForChange(NOTIFY_CHANNELS.events, idle, 30);
      const elapsed = Date.now() - started;
      expect(elapsed).toBeGreaterThanOrEqual(15);
      expect(elapsed).toBeLessThan(1_000);

      const waiter = hub.waitForChange(
        NOTIFY_CHANNELS.jobs,
        hub.snapshot(NOTIFY_CHANNELS.jobs),
        5_000,
      );
      const closeStarted = Date.now();
      const closing = hub.close();
      await withTimeout(waiter, 1_500, "close wakeup");
      expect(Date.now() - closeStarted).toBeLessThan(1_500);
      await closing;
    });
  });

  it("enqueueing a job wakes job waiters", async () => {
    await withHub(async (hub) => {
      const before = hub.snapshot(NOTIFY_CHANNELS.jobs);
      const { job, existing } = await enqueueJob(env.db, env.workspace.id, connectionA);
      expect(existing).toBe(false);
      expect(job.status).toBe("pending");
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.jobs, before, 1_000),
        1_500,
        "enqueue notify",
      );
      expect(hub.snapshot(NOTIFY_CHANNELS.jobs)).toBeGreaterThan(before);
    });
  });

  it("requestCancel notifies the cancel channel for active jobs", async () => {
    await withHub(async (hub) => {
      const { job } = await enqueueJob(env.db, env.workspace.id, connectionA);
      const claimed = await claimJob(env.db);
      expect(claimed?.id).toBe(job.id);

      const seen = Promise.withResolvers<string>();
      const off = hub.on(NOTIFY_CHANNELS.cancel, (payload) => {
        if (payload === job.id) seen.resolve(payload);
      });
      try {
        expect(await requestCancel(env.db, env.workspace.id, job.id)).toBe(true);
        expect(await withTimeout(seen.promise, 1_500, "cancel notify")).toBe(job.id);
      } finally {
        off();
      }
    });
  });

  it("scheduleRetry and lease reaping notify job waiters", async () => {
    await withHub(async (hub) => {
      const { job } = await enqueueJob(env.db, env.workspace.id, connectionA);
      const claimed = await claimJob(env.db);
      expect(claimed?.id).toBe(job.id);

      const beforeRetry = hub.snapshot(NOTIFY_CHANNELS.jobs);
      expect(
        await scheduleRetry(
          env.db,
          job.id,
          { class: "transient", message: "temporary failure" },
          3_600,
          claimed!.attempts,
          claimed!.lease_id!,
        ),
      ).toBe(true);
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.jobs, beforeRetry, 1_000),
        1_500,
        "retry notify",
      );

      await env.db.query(
        `update jobs
         set status = 'running', attempts = 1, lease_expires_at = now() - interval '1 minute'
         where id = $1`,
        [job.id],
      );
      const beforeReap = hub.snapshot(NOTIFY_CHANNELS.jobs);
      const reaped = await reapExpiredLeases(env.db);
      expect(reaped.requeued).toBe(1);
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.jobs, beforeReap, 1_000),
        1_500,
        "reaper notify",
      );
    });
  });

  it("bounded queue-depth check rejects with the existing queue-full error", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionA);
    await env.db.query(
      `insert into jobs (id, workspace_id, connection_id, trigger, status)
       values ($1, $2, $3, 'manual', 'pending')`,
      [randomUUID(), env.workspace.id, connectionA],
    );
    expect(job.status).toBe("pending");
    await expect(
      enqueueJob(env.db, env.workspace.id, connectionB, "manual", { maxQueueDepth: 2 }),
    ).rejects.toThrow("queue is full: 2 pending jobs (limit 2)");
  });

  it("per-connection enqueue lock does not block another connection", async () => {
    const locker = await env.db.pool.connect();
    let holds = false;
    try {
      await locker.query("begin");
      await locker.query(
        "select pg_advisory_xact_lock(hashtext('gasbyte.queue'), hashtext($1::text))",
        [connectionA],
      );
      holds = true;

      let resolvedA = false;
      const enqueueA = enqueueJob(env.db, env.workspace.id, connectionA).then((result) => {
        resolvedA = true;
        return result;
      });
      await waitFor(async () => {
        const waiting = await env.db.query<{ n: number }>(
          `select count(*)::int as n from pg_locks
           where locktype = 'advisory' and not granted and pid <> pg_backend_pid()`,
        );
        return (waiting.rows[0]?.n ?? 0) >= 1;
      }, 2_000);
      expect(resolvedA).toBe(false);

      const resultB = await withTimeout(
        enqueueJob(env.db, env.workspace.id, connectionB),
        2_000,
        "enqueue for connection B",
      );
      expect(resultB.existing).toBe(false);
      expect(resolvedA).toBe(false);

      await locker.query("commit");
      holds = false;
      const resultA = await withTimeout(enqueueA, 2_000, "enqueue for connection A");
      expect(resultA.existing).toBe(false);
      expect(resolvedA).toBe(true);
    } finally {
      if (holds) await locker.query("rollback").catch(() => undefined);
      locker.release();
    }
  });

  it("heartbeatStatus reports lease ownership and cancel request", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionA);
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(job.id);

    expect(
      await heartbeatStatus(env.db, job.id, claimed!.attempts, claimed!.lease_id!),
    ).toEqual({ held: true, cancelRequested: false });

    expect(await requestCancel(env.db, env.workspace.id, job.id)).toBe(true);
    expect(
      await heartbeatStatus(env.db, job.id, claimed!.attempts, claimed!.lease_id!),
    ).toEqual({ held: true, cancelRequested: true });
    expect(await heartbeat(env.db, job.id, claimed!.attempts, claimed!.lease_id!)).toBe(true);

    expect(
      await heartbeatStatus(env.db, job.id, claimed!.attempts + 1, claimed!.lease_id!),
    ).toEqual({ held: false, cancelRequested: false });
    expect(await heartbeat(env.db, job.id, claimed!.attempts, randomUUID())).toBe(false);
  });

  it("emitting and replaying deliveries notifies event waiters", async () => {
    await withHub(async (hub) => {
      const trigger = await createTrigger(env.db, env.workspace.id, {
        name: "notify-hook",
        url: "http://127.0.0.1:9/hook",
        events: ["sync.queued"],
        payload_format: "legacy_alert",
        allow_private_network: true,
      });
      const beforeEmit = hub.snapshot(NOTIFY_CHANNELS.events);
      const inserted = await emitEvent(env.db, {
        type: "sync.queued",
        workspaceId: env.workspace.id,
        connectionId: connectionA,
        data: { connection: { id: connectionA } },
      });
      expect(inserted).toBe(1);
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.events, beforeEmit, 1_000),
        1_500,
        "event emit notify",
      );

      const delivery = await env.db.query<{ id: string }>(
        "select id from event_deliveries where trigger_id = $1",
        [trigger.id],
      );
      const deliveryId = delivery.rows[0]!.id;
      await env.db.query("update event_deliveries set status = 'dead' where id = $1", [deliveryId]);

      const beforeReplay = hub.snapshot(NOTIFY_CHANNELS.events);
      expect(await replayDelivery(env.db, env.workspace.id, trigger.id, deliveryId)).toBe(true);
      await withTimeout(
        hub.waitForChange(NOTIFY_CHANNELS.events, beforeReplay, 1_000),
        1_500,
        "event replay notify",
      );
    });
  });

  it("runWorker wakes immediately when a job is enqueued", async () => {
    const hub = new NotificationHub(env.db);
    await hub.ready();
    let stopping = false;
    const idle = Promise.withResolvers<void>();
    const worker = runWorker({
      db: env.db,
      secretBox: env.secretBox,
      pollMs: 60_000,
      logToConsole: false,
      shouldStop: () => stopping,
      onIdle: () => idle.resolve(),
      notifications: hub,
    });
    try {
      await withTimeout(idle.promise, 5_000, "worker idle");
      const started = Date.now();
      const { job } = await enqueueJob(env.db, env.workspace.id, connectionA);
      await waitFor(async () => {
        const row = await env.db.query<{ status: string }>(
          "select status from jobs where id = $1",
          [job.id],
        );
        return row.rows[0]?.status === "succeeded";
      }, 5_000);
      expect(Date.now() - started).toBeLessThan(5_000);
    } finally {
      stopping = true;
      await hub.close();
      await worker;
    }
    const logs = await env.db.query<{ message: string }>(
      "select message from job_logs where job_id = (select id from jobs order by created_at desc limit 1)",
    );
    expect(logs.rows.some((row) => row.message.includes("attempt 1 succeeded"))).toBe(true);
  }, 15_000);
});
