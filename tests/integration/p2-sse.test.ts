import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { buildServer } from "../../src/api/server.ts";
import {
  claimJob,
  enqueueJob,
  finishJob,
  markRunningWithStart,
  startAttempt,
  updateAttemptProgress,
} from "../../src/db/queue.ts";
import { appendLog, appendLogs, listLogs } from "../../src/db/repo.ts";

const token = "sse-test-token";
const authHeaders = { authorization: `Bearer ${token}` };

let env: TestEnv;
let app: FastifyInstance;
let baseUrl: string;
let connectionId: string;

interface StreamHandle {
  events: Array<Record<string, any>>;
  waitFor: (predicate: (event: Record<string, any>) => boolean, timeoutMs?: number) => Promise<Record<string, any>>;
  waitDone: (timeoutMs?: number) => Promise<void>;
  close: () => void;
}

async function openJobStream(
  jobId: string,
  options: { after?: number } = {},
): Promise<StreamHandle> {
  const controller = new AbortController();
  const query = options.after === undefined ? "" : `?after=${options.after}`;
  const response = await fetch(`${baseUrl}/api/jobs/${jobId}/events${query}`, {
    headers: { accept: "text/event-stream", ...authHeaders },
    signal: controller.signal,
  });
  if (!response.ok || !response.body) {
    throw new Error(`stream failed: ${response.status} ${await response.text()}`);
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const events: Array<Record<string, any>> = [];
  const waiters = new Set<() => void>();
  let buffer = "";
  let ended = false;
  let streamError: unknown = null;
  const wake = (): void => {
    for (const waiter of [...waiters]) waiter();
  };
  void (async () => {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        for (;;) {
          const match = /\r?\n\r?\n/.exec(buffer);
          if (!match) break;
          const frame = buffer.slice(0, match.index);
          buffer = buffer.slice(match.index + match[0].length);
          const data = frame
            .split(/\r?\n/)
            .filter((line) => line.startsWith("data:"))
            .map((line) => line.slice(5).trimStart())
            .join("\n");
          if (!data) continue;
          events.push(JSON.parse(data) as Record<string, any>);
          wake();
        }
      }
    } catch (error) {
      if (!controller.signal.aborted) streamError = error;
    } finally {
      ended = true;
      wake();
    }
  })();

  const waitFor = (
    predicate: (event: Record<string, any>) => boolean,
    timeoutMs = 5_000,
  ): Promise<Record<string, any>> =>
    new Promise((resolve, reject) => {
      const check = (): void => {
        const found = events.find(predicate);
        if (found) {
          cleanup();
          resolve(found);
          return;
        }
        if (ended) {
          cleanup();
          reject(new Error(`stream ended before event: ${JSON.stringify(events)}`));
        }
      };
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`timed out waiting for event: ${JSON.stringify(events)}`));
      }, timeoutMs);
      const cleanup = (): void => {
        clearTimeout(timer);
        waiters.delete(check);
      };
      waiters.add(check);
      check();
    });

  const waitDone = (timeoutMs = 5_000): Promise<void> =>
    new Promise((resolve, reject) => {
      const check = (): void => {
        if (!ended) return;
        cleanup();
        if (streamError) reject(streamError instanceof Error ? streamError : new Error(String(streamError)));
        else resolve();
      };
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`timed out waiting for stream end: ${JSON.stringify(events)}`));
      }, timeoutMs);
      const cleanup = (): void => {
        clearTimeout(timer);
        waiters.delete(check);
      };
      waiters.add(check);
      check();
    });

  return {
    events,
    waitFor,
    waitDone,
    close: () => controller.abort(),
  };
}

describe("job SSE stream", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    const created = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "sse-connection",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [{ stream: "items", read: "full_refresh", write: "append", primaryKeys: ["id"] }],
      },
    );
    connectionId = created.connection.id;
    app = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      logger: false,
      webRoot: "/nonexistent",
    });
    baseUrl = await app.listen({ port: 0, host: "127.0.0.1" });
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from job_logs");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await app?.close();
    await env?.stop();
  });

  it("delivers logs and job updates via notifications and flushes a final log after terminal", async () => {
    const previousFallback = process.env.GASBYTE_SSE_FALLBACK_MS;
    process.env.GASBYTE_SSE_FALLBACK_MS = "8000";
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId, "manual");
    const stream = await openJobStream(job.id);
    try {
      const initial = await stream.waitFor((event) => event.type === "job");
      expect(initial.job.status).toBe("pending");
      expect(Array.isArray(initial.attempts)).toBe(true);

      const started = Date.now();
      await appendLog(env.db, job.id, 1, "info", "hello");
      const log = await stream.waitFor((event) => event.type === "log" && event.message === "hello");
      expect(Date.now() - started).toBeLessThan(2_000);
      expect(Number(log.id)).toBeGreaterThan(0);
      expect(log.attempt).toBe(1);
      expect(log.level).toBe("info");

      await appendLogs(env.db, job.id, 1, [
        { level: "warn", message: "batch-1" },
        { level: "info", message: "batch-2" },
      ]);
      await stream.waitFor((event) => event.type === "log" && event.message === "batch-2");

      const claimed = await claimJob(env.db);
      expect(claimed?.id).toBe(job.id);
      await stream.waitFor((event) => event.type === "job" && event.job.status === "claimed");

      const running = await markRunningWithStart(env.db, job.id, 1, claimed!.lease_id!);
      expect(running.ok).toBe(true);
      await stream.waitFor((event) => event.type === "job" && event.job.status === "running");

      const attempt = await startAttempt(env.db, claimed!);
      await updateAttemptProgress(
        env.db,
        attempt.id,
        { records: 5, plannedRecords: 10 },
        { jobId: job.id, attempt: 1, leaseId: claimed!.lease_id! },
      );
      const progress = await stream.waitFor(
        (event) => event.type === "job" && event.job.progress_done === 5,
      );
      expect(progress.attempts.length).toBe(1);
      expect(progress.attempts[0].records).toBe(5);

      const finished = await finishJob(env.db, job.id, "succeeded", undefined, 1, claimed!.lease_id!);
      expect(finished).toBe(true);
      await stream.waitFor((event) => event.type === "job" && event.job.status === "succeeded");

      await appendLog(env.db, job.id, 1, "info", "final");
      await stream.waitFor((event) => event.type === "log" && event.message === "final");
      await stream.waitDone();
      const finalIndex = stream.events.findIndex(
        (event) => event.type === "log" && event.message === "final",
      );
      const endIndex = stream.events.findIndex((event) => event.type === "end");
      expect(endIndex).toBeGreaterThan(finalIndex);
      expect(stream.events[endIndex]?.status).toBe("succeeded");

      const unauthorized = await fetch(`${baseUrl}/api/jobs/${job.id}/events`);
      expect(unauthorized.status).toBe(401);
    } finally {
      stream.close();
      if (previousFallback === undefined) delete process.env.GASBYTE_SSE_FALLBACK_MS;
      else process.env.GASBYTE_SSE_FALLBACK_MS = previousFallback;
    }
  });

  it("resumes after a log cursor without replaying earlier logs", async () => {
    const { job } = await enqueueJob(env.db, env.workspace.id, connectionId, "manual");
    await appendLog(env.db, job.id, 1, "info", "first");
    await appendLog(env.db, job.id, 1, "info", "second");
    await appendLog(env.db, job.id, 1, "info", "third");
    const firstLog = (await listLogs(env.db, job.id, { limit: 1 }))[0]!;
    const finished = await finishJob(env.db, job.id, "cancelled");
    expect(finished).toBe(true);

    const stream = await openJobStream(job.id, { after: Number(firstLog.id) });
    try {
      await stream.waitFor((event) => event.type === "end" && event.status === "cancelled");
      await stream.waitDone();
      const messages = stream.events
        .filter((event) => event.type === "log")
        .map((event) => event.message);
      expect(messages).toEqual(["second", "third"]);
    } finally {
      stream.close();
    }
  });
});
