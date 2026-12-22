import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, seedItems, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import {
  claimJob,
  enqueueJob,
  enqueueJobInTransaction,
  finishAttempt,
  finishJob,
  heartbeat,
  markRunningWithStart,
  reapExpiredLeases,
  requestCancel,
  scheduleRetry,
  startAttempt,
  updateAttemptProgress,
} from "../../src/db/queue.ts";
import { loadStates, saveState } from "../../src/db/repo.ts";
import { FileBlobStore } from "../../src/runtime/blob-store.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

let env: TestEnv;
let connectionId: string;

describe("queue lease fencing and maintenance primitives", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 1, 0);
    const endpoints = await createPgEndpoints(env);
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "fencing-connection",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [{ stream: "items", read: "full_refresh", write: "append" }],
      },
    );
    connectionId = bundle.connection.id;
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from event_log");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await env?.stop();
  });

  it("enqueueJobInTransaction enqueues atomically and reuses active jobs", async () => {
    const first = await env.db.transaction((client) =>
      enqueueJobInTransaction(client, env.workspace.id, connectionId),
    );
    expect(first.existing).toBe(false);
    expect(first.job.status).toBe("pending");
    expect(first.job.lease_id).toBeNull();

    const second = await env.db.transaction((client) =>
      enqueueJobInTransaction(client, env.workspace.id, connectionId),
    );
    expect(second.existing).toBe(true);
    expect(second.job.id).toBe(first.job.id);

    const events = await env.db.query<{ type: string }>(
      "select type from event_log where job_id = $1 and type = 'sync.queued'",
      [first.job.id],
    );
    expect(events.rows).toHaveLength(1);
  });

  it("uses GASBYTE_JOB_LEASE_SECONDS for claims and heartbeats", async () => {
    const previous = process.env.GASBYTE_JOB_LEASE_SECONDS;
    process.env.GASBYTE_JOB_LEASE_SECONDS = "300";
    try {
      const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
      const claimed = await claimJob(env.db);
      expect(claimed?.id).toBe(job.id);
      const claimedLease = await env.db.query<{ seconds: number }>(
        `select extract(epoch from (lease_expires_at - now()))::double precision as seconds
         from jobs where id = $1`,
        [job.id],
      );
      expect(Number(claimedLease.rows[0]?.seconds)).toBeGreaterThan(200);
      expect(Number(claimedLease.rows[0]?.seconds)).toBeLessThanOrEqual(300);

      await env.db.query(
        "update jobs set lease_expires_at = now() + interval '10 seconds' where id = $1",
        [job.id],
      );
      expect(await heartbeat(env.db, job.id, claimed!.attempts, claimed!.lease_id!)).toBe(true);
      const renewedLease = await env.db.query<{ seconds: number }>(
        `select extract(epoch from (lease_expires_at - now()))::double precision as seconds
         from jobs where id = $1`,
        [job.id],
      );
      expect(Number(renewedLease.rows[0]?.seconds)).toBeGreaterThan(200);
      expect(Number(renewedLease.rows[0]?.seconds)).toBeLessThanOrEqual(300);
    } finally {
      if (previous === undefined) delete process.env.GASBYTE_JOB_LEASE_SECONDS;
      else process.env.GASBYTE_JOB_LEASE_SECONDS = previous;
    }
  });

  it("rejects writes from a stale lease and accepts the current owner", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(job.id);
    expect(claimed?.lease_id).toBeTruthy();
    const lease1 = claimed!.lease_id!;
    const attempt = await startAttempt(env.db, claimed!);
    const started = await markRunningWithStart(env.db, job.id, claimed!.attempts, lease1);
    expect(started.ok).toBe(true);
    const fence1 = { jobId: job.id, attempt: claimed!.attempts, leaseId: lease1 };

    await updateAttemptProgress(
      env.db,
      attempt.id,
      { records: 7, plannedRecords: 10 },
      fence1,
    );
    const progress = await env.db.query<{ records: number; planned_records: number }>(
      "select records::int as records, planned_records::int as planned_records from attempts where id = $1",
      [attempt.id],
    );
    expect(progress.rows[0]).toEqual({ records: 7, planned_records: 10 });

    const wrongLease = randomUUID();
    expect(await heartbeat(env.db, job.id, claimed!.attempts, wrongLease)).toBe(false);

    // Simulate another worker taking over the lease without touching the attempt row.
    const lease2 = randomUUID();
    await env.db.query("update jobs set lease_id = $2 where id = $1", [job.id, lease2]);

    await updateAttemptProgress(env.db, attempt.id, { records: 99, plannedRecords: 10 }, fence1);
    await finishAttempt(
      env.db,
      attempt.id,
      "succeeded",
      { records: 99, bytes: 5 },
      undefined,
      fence1,
    );
    const afterStale = await env.db.query<{
      status: string;
      records: number;
      planned_records: number;
    }>(
      "select status, records::int as records, planned_records::int as planned_records from attempts where id = $1",
      [attempt.id],
    );
    expect(afterStale.rows[0]).toEqual({ status: "running", records: 7, planned_records: 10 });

    expect(await heartbeat(env.db, job.id, claimed!.attempts, lease1)).toBe(false);
    expect(await finishJob(env.db, job.id, "succeeded", undefined, claimed!.attempts, lease1)).toBe(false);
    expect(
      await scheduleRetry(
        env.db,
        job.id,
        { class: "transient", message: "stale" },
        60,
        claimed!.attempts,
        lease1,
      ),
    ).toBe(false);

    const fence2 = { jobId: job.id, attempt: claimed!.attempts, leaseId: lease2 };
    await updateAttemptProgress(env.db, attempt.id, { records: 8, plannedRecords: 10 }, fence2);
    await finishAttempt(
      env.db,
      attempt.id,
      "succeeded",
      { records: 8, bytes: 2 },
      undefined,
      fence2,
    );
    const finishedAttempt = await env.db.query<{ status: string; records: number }>(
      "select status, records::int as records from attempts where id = $1",
      [attempt.id],
    );
    expect(finishedAttempt.rows[0]).toEqual({ status: "succeeded", records: 8 });

    expect(await finishJob(env.db, job.id, "succeeded", undefined, claimed!.attempts, lease2)).toBe(true);
    const terminal = await env.db.query<{ status: string; lease_id: string | null }>(
      "select status, lease_id from jobs where id = $1",
      [job.id],
    );
    expect(terminal.rows[0]).toEqual({ status: "succeeded", lease_id: null });
  });

  it("cancels pending jobs immediately and reaps expired cancelled jobs", async () => {
    const pending = await enqueueJob(env.db, env.workspace.id, connectionId);
    expect(await requestCancel(env.db, env.workspace.id, pending.job.id)).toBe(true);
    const cancelledPending = await env.db.query<{
      status: string;
      error_class: string | null;
      cancel_requested: boolean;
      lease_id: string | null;
      finished_at: Date | null;
    }>(
      `select status, error_class, cancel_requested, lease_id, finished_at
       from jobs where id = $1`,
      [pending.job.id],
    );
    expect(cancelledPending.rows[0]).toMatchObject({
      status: "cancelled",
      error_class: "cancelled",
      cancel_requested: true,
      lease_id: null,
    });
    expect(cancelledPending.rows[0]!.finished_at).toBeInstanceOf(Date);
    const pendingEvents = await env.db.query<{ type: string }>(
      "select type from event_log where job_id = $1 and type = 'sync.cancelled'",
      [pending.job.id],
    );
    expect(pendingEvents.rows).toHaveLength(1);

    const running = await enqueueJob(env.db, env.workspace.id, connectionId);
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(running.job.id);
    const attempt = await startAttempt(env.db, claimed!);
    await markRunningWithStart(env.db, claimed!.id, claimed!.attempts, claimed!.lease_id!);
    expect(await requestCancel(env.db, env.workspace.id, running.job.id)).toBe(true);
    const stillRunning = await env.db.query<{ status: string; cancel_requested: boolean }>(
      "select status, cancel_requested from jobs where id = $1",
      [running.job.id],
    );
    expect(stillRunning.rows[0]).toEqual({ status: "running", cancel_requested: true });

    await env.db.query(
      "update jobs set lease_expires_at = now() - interval '1 minute' where id = $1",
      [running.job.id],
    );
    const reaped = await reapExpiredLeases(env.db);
    expect(reaped.cancelled).toBe(1);
    expect(reaped.cancelledJobs.map((job) => job.id)).toEqual([running.job.id]);

    const reapedJob = await env.db.query<{
      status: string;
      error_class: string | null;
      lease_id: string | null;
      lease_expires_at: Date | null;
      finished_at: Date | null;
    }>(
      `select status, error_class, lease_id, lease_expires_at, finished_at
       from jobs where id = $1`,
      [running.job.id],
    );
    expect(reapedJob.rows[0]).toEqual({
      status: "cancelled",
      error_class: "cancelled",
      lease_id: null,
      lease_expires_at: null,
      finished_at: reapedJob.rows[0]!.finished_at,
    });
    expect(reapedJob.rows[0]!.finished_at).toBeInstanceOf(Date);

    const reapedAttempt = await env.db.query<{
      status: string;
      error_class: string | null;
      error_message: string | null;
      finished_at: Date | null;
    }>("select status, error_class, error_message, finished_at from attempts where id = $1", [
      attempt.id,
    ]);
    expect(reapedAttempt.rows[0]).toMatchObject({
      status: "cancelled",
      error_class: "cancelled",
      error_message: "cancelled",
    });
    expect(reapedAttempt.rows[0]!.finished_at).toBeInstanceOf(Date);
  });

  it("atomically fences state writes and uses content-addressed blob keys", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
    const claimed = await claimJob(env.db);
    const lease = claimed!.lease_id!;
    await startAttempt(env.db, claimed!);
    await markRunningWithStart(env.db, job.id, claimed!.attempts, lease);
    const fence = { jobId: job.id, attempt: claimed!.attempts, leaseId: lease };

    await saveState(
      env.db,
      connectionId,
      "src",
      "items",
      { version: 1, data: { cursor: "one" } },
      { fence },
    );
    const wrongFence = { ...fence, leaseId: randomUUID() };
    await expect(
      saveState(env.db, connectionId, "src", "items", { version: 2, data: { cursor: "bad" } }, {
        fence: wrongFence,
      }),
    ).rejects.toMatchObject({
      errorClass: "platform",
      message: "lease lost; another worker owns this job",
    });

    await env.db.query(
      "update jobs set lease_expires_at = now() - interval '1 minute' where id = $1",
      [job.id],
    );
    await expect(
      saveState(env.db, connectionId, "src", "items", { version: 3, data: { cursor: "expired" } }, {
        fence,
      }),
    ).rejects.toMatchObject({ errorClass: "platform" });
    const unchanged = await env.db.query<{ version: number; data: unknown }>(
      "select version, data from states where connection_id = $1 and namespace = 'src' and stream = 'items'",
      [connectionId],
    );
    expect(unchanged.rows[0]).toEqual({ version: 1, data: { cursor: "one" } });

    await env.db.query(
      "update jobs set lease_expires_at = now() + interval '90 seconds' where id = $1",
      [job.id],
    );
    const blobDir = mkdtempSync(join(tmpdir(), "gasbyte-state-blobs-"));
    try {
      const store = new FileBlobStore(blobDir);
      const payload = { payload: "x".repeat(2_000) };
      await saveState(
        env.db,
        connectionId,
        "src",
        "items",
        { version: 4, data: payload },
        { fence, blobs: store, thresholdBytes: 100 },
      );
      await saveState(
        env.db,
        connectionId,
        "src",
        "orders",
        { version: 1, data: payload },
        { fence, blobs: store, thresholdBytes: 100 },
      );
      await saveState(
        env.db,
        connectionId,
        "other",
        "items",
        { version: 1, data: payload },
        { fence, blobs: store, thresholdBytes: 100 },
      );
      const rows = await env.db.query<{
        namespace: string;
        stream: string;
        data: unknown;
        blob_uri: string | null;
      }>(
        "select namespace, stream, data, blob_uri from states where connection_id = $1",
        [connectionId],
      );
      const byStream = new Map(rows.rows.map((row) => [`${row.namespace}.${row.stream}`, row]));
      const items = byStream.get("src.items")!;
      const orders = byStream.get("src.orders")!;
      const other = byStream.get("other.items")!;
      for (const row of [items, orders, other]) {
        expect(row.data).toBeNull();
        expect(row.blob_uri).toMatch(new RegExp(`^blob://states/${connectionId}/[0-9a-f]{64}/[0-9a-f]{64}/[0-9a-f]{64}\\.json$`));
      }
      expect(new Set([items.blob_uri, orders.blob_uri, other.blob_uri]).size).toBe(3);

      const loaded = await loadStates(env.db, connectionId, store);
      expect(loaded.get("src.items")!.data).toEqual(payload);
      expect(loaded.get("src.orders")!.data).toEqual(payload);
      expect(loaded.get("other.items")!.data).toEqual(payload);
    } finally {
      rmSync(blobDir, { recursive: true, force: true });
    }
  });
});
