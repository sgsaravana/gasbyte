import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, seedItems, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import {
  backoffSeconds,
  claimJob,
  enqueueJob,
  finishJob,
  heartbeat,
  markRunning,
  reapExpiredLeases,
  scheduleRetry,
} from "../../src/db/queue.ts";

let env: TestEnv;
let connectionId: string;

describe("queue retry and lease recovery", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 1, 0);
    const endpoints = await createPgEndpoints(env);
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "retry-connection",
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
    connectionId = bundle.connection.id;
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await env?.stop();
  });

  it("backs off exponentially with bounded jitter", () => {
    for (let attempt = 1; attempt <= 6; attempt += 1) {
      const base = Math.min(30 * 2 ** (attempt - 1), 1800);
      const delay = backoffSeconds(attempt);
      expect(delay).toBeGreaterThanOrEqual(base);
      expect(delay).toBeLessThanOrEqual(base + 4);
    }
    expect(backoffSeconds(10)).toBeGreaterThanOrEqual(1800);
    expect(backoffSeconds(10)).toBeLessThanOrEqual(1804);
  });

  it("requeues a retry behind its visibility delay", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
    await env.db.query("update jobs set status = 'running', attempts = 1 where id = $1", [job.id]);

    await scheduleRetry(env.db, job.id, { class: "transient", message: "temporary failure" }, 3600);
    const retry = await env.db.query<{ status: string; visible_at: Date; lease_expires_at: Date | null }>(
      "select status, visible_at, lease_expires_at from jobs where id = $1",
      [job.id],
    );
    expect(retry.rows[0]?.status).toBe("pending");
    expect(retry.rows[0]?.lease_expires_at).toBeNull();
    expect(retry.rows[0]?.visible_at.getTime()).toBeGreaterThan(Date.now());
    expect(await claimJob(env.db)).toBeNull();

    await env.db.query("update jobs set visible_at = now() - interval '1 second' where id = $1", [job.id]);
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(job.id);
    expect(claimed?.attempts).toBe(2);
  });

  it("fences a worker whose lease was requeued or reclaimed", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
    const first = await claimJob(env.db);
    expect(first?.id).toBe(job.id);
    expect(first?.attempts).toBe(1);

    await env.db.query(
      "update jobs set lease_expires_at = now() - interval '1 minute' where id = $1",
      [job.id],
    );
    const reaped = await reapExpiredLeases(env.db);
    expect(reaped.requeued).toBe(1);

    // The reaper requeued the job, so the original attempt no longer owns it.
    expect(await heartbeat(env.db, job.id, first!.attempts)).toBe(false);
    expect(
      await scheduleRetry(env.db, job.id, { class: "transient", message: "stale" }, 60, first!.attempts),
    ).toBe(false);
    expect(await finishJob(env.db, job.id, "succeeded", undefined, first!.attempts)).toBe(false);
    const pending = await env.db.query<{ status: string; attempts: number }>(
      "select status, attempts from jobs where id = $1",
      [job.id],
    );
    expect(pending.rows[0]).toEqual({ status: "pending", attempts: 1 });

    await env.db.query("update jobs set visible_at = now() - interval '1 second' where id = $1", [job.id]);
    const second = await claimJob(env.db);
    expect(second?.id).toBe(job.id);
    expect(second?.attempts).toBe(2);
    expect(await markRunning(env.db, job.id, first!.attempts)).toBe(false);
    expect(await markRunning(env.db, job.id, second!.attempts)).toBe(true);

    // The original attempt cannot heartbeat over or finish the new owner's job.
    expect(await heartbeat(env.db, job.id, first!.attempts)).toBe(false);
    expect(
      await scheduleRetry(env.db, job.id, { class: "transient", message: "stale" }, 60, first!.attempts),
    ).toBe(false);
    expect(await finishJob(env.db, job.id, "failed", undefined, first!.attempts)).toBe(false);
    expect(await finishJob(env.db, job.id, "succeeded", undefined, second!.attempts)).toBe(true);

    const terminal = await env.db.query<{ status: string }>("select status from jobs where id = $1", [job.id]);
    expect(terminal.rows[0]?.status).toBe("succeeded");
  });

  it("requeues expired leases and fails after maximum attempts", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(job.id);

    await env.db.query(
      "update jobs set attempts = 1, lease_expires_at = now() - interval '1 minute' where id = $1",
      [job.id],
    );
    const requeued = await reapExpiredLeases(env.db);
    expect(requeued.requeued).toBe(1);
    const pending = await env.db.query<{ status: string; attempts: number; visible_at: Date }>(
      "select status, attempts, visible_at from jobs where id = $1",
      [job.id],
    );
    expect(pending.rows[0]?.status).toBe("pending");
    expect(pending.rows[0]?.attempts).toBe(1);
    expect(pending.rows[0]?.visible_at.getTime()).toBeGreaterThan(Date.now());

    await env.db.query(
      "update jobs set status = 'running', attempts = max_attempts, lease_expires_at = now() - interval '1 minute' where id = $1",
      [job.id],
    );
    const failed = await reapExpiredLeases(env.db);
    expect(failed.failed).toBe(1);
    const terminal = await env.db.query<{ status: string; error_class: string | null }>(
      "select status, error_class from jobs where id = $1",
      [job.id],
    );
    expect(terminal.rows[0]?.status).toBe("failed");
    expect(terminal.rows[0]?.error_class).toBe("platform");
  });
});
