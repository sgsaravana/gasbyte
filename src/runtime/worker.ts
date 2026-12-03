import type { Db } from "../db/client.ts";
import { appendLog, deleteLogsBefore } from "../db/repo.ts";
import {
  backoffSeconds,
  claimJob,
  finishAttempt,
  finishJob,
  heartbeat,
  isCancelRequested,
  markRunning,
  reapExpiredLeases,
  scheduleRetry,
  startAttempt,
} from "../db/queue.ts";
import type { SecretBox } from "../core/crypto.ts";
import type { BlobStore } from "./blob-store.ts";
import { classifyError, publicError } from "../core/errors.ts";
import { runSync, type AttemptResult } from "./engine.ts";
import { sendAlert } from "./alerts.ts";

export interface WorkerDeps {
  db: Db;
  secretBox: SecretBox;
  batchSize?: number;
  blobs?: BlobStore;
  logToConsole?: boolean;
}

export interface ProcessResult {
  processed: boolean;
  jobId?: string;
  status?: AttemptResult["status"];
  attempts?: number;
}

function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

export async function processNextJob(deps: WorkerDeps): Promise<ProcessResult> {
  const job = await claimJob(deps.db);
  if (!job) return { processed: false };

  if (job.cancel_requested) {
    await finishJob(deps.db, job.id, "cancelled", undefined, job.attempts);
    return { processed: true, jobId: job.id, status: "cancelled" };
  }

  const attempt = await startAttempt(deps.db, job);

  let logTail: Promise<void> = Promise.resolve();
  const log = (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string): void => {
    if (deps.logToConsole !== false) {
      console.log(JSON.stringify({ level, job: job.id, attempt: attempt.n, msg: message.slice(0, 500) }));
    }
    logTail = logTail
      .then(() => appendLog(deps.db, job.id, attempt.n, level, message))
      .catch(() => undefined);
  };

  if (!(await markRunning(deps.db, job.id, job.attempts))) {
    log("WARN", "lease lost before the attempt started");
    await finishAttempt(deps.db, attempt.id, "failed", { records: 0, bytes: 0 }, {
      class: "platform",
      message: "lease lost before run",
    });
    await logTail;
    return { processed: true, jobId: job.id, status: "failed", attempts: job.attempts };
  }

  const controller = new AbortController();
  const timeoutSeconds = Math.max(1, job.timeout_seconds ?? 86_400);
  let timedOut = false;
  const timeoutTimer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, Math.min(timeoutSeconds * 1000, 2_147_483_647));
  const heartbeatTimer = setInterval(() => {
    void heartbeat(deps.db, job.id, job.attempts)
      .then((held) => {
        if (!held) controller.abort();
      })
      .catch(() => undefined);
  }, 15_000);
  const cancelTimer = setInterval(() => {
    void isCancelRequested(deps.db, job.id)
      .then((requested) => {
        if (requested) controller.abort();
      })
      .catch(() => undefined);
  }, 2_000);

  let result: AttemptResult;
  try {
    result = await runSync(
      { db: deps.db, secretBox: deps.secretBox, logger: log, batchSize: deps.batchSize, blobs: deps.blobs },
      job,
      controller.signal,
    );
  } catch (error) {
    const classified = classifyError(error);
    result = {
      status: "failed",
      records: attempt.records,
      bytes: attempt.bytes,
      batches: 0,
      errorClass: classified.errorClass,
      retryable: classified.retryable,
      message: publicError(error),
    };
  } finally {
    clearTimeout(timeoutTimer);
    clearInterval(heartbeatTimer);
    clearInterval(cancelTimer);
  }

  if (timedOut) {
    result = {
      status: "failed",
      records: result.records,
      bytes: result.bytes,
      batches: result.batches,
      errorClass: "platform",
      retryable: true,
      message: `job timed out after ${timeoutSeconds}s`,
    };
  }

  const stats = { records: result.records, bytes: result.bytes };

  if (result.status === "succeeded") {
    await finishAttempt(deps.db, attempt.id, "succeeded", stats);
    if (await finishJob(deps.db, job.id, "succeeded", undefined, job.attempts)) {
      log("INFO", `attempt ${attempt.n} succeeded`);
      await sendAlert(deps.db, job.workspace_id, "sync_succeeded", {
        connection: { id: job.connection_id },
        job: { id: job.id, records: result.records, bytes: result.bytes },
      });
    } else {
      log("WARN", `attempt ${attempt.n} succeeded but the lease was lost; another worker owns the job`);
    }
  } else if (result.status === "cancelled") {
    await finishAttempt(deps.db, attempt.id, "cancelled", stats, { class: "cancelled", message: "cancelled" });
    if (await finishJob(deps.db, job.id, "cancelled", { class: "cancelled", message: "cancelled" }, job.attempts)) {
      log("WARN", `attempt ${attempt.n} cancelled`);
    }
  } else {
    const error = { class: result.errorClass ?? "platform", message: result.message ?? "unknown error" };
    await finishAttempt(deps.db, attempt.id, "failed", stats, error);
    if (result.retryable === true && job.attempts < job.max_attempts) {
      const delay = backoffSeconds(job.attempts);
      if (await scheduleRetry(deps.db, job.id, error, delay, job.attempts)) {
        log("WARN", `attempt ${attempt.n} failed (${error.class}); retrying in ${delay}s`);
      } else {
        log("WARN", `attempt ${attempt.n} failed but the lease was lost; another worker owns the job`);
      }
    } else if (await finishJob(deps.db, job.id, "failed", error, job.attempts)) {
      log("ERROR", `attempt ${attempt.n} failed permanently: ${error.message}`);
      await sendAlert(deps.db, job.workspace_id, "job_failed", {
        connection: { id: job.connection_id },
        job: { id: job.id, attempts: job.attempts },
        error,
      });
    } else {
      log("WARN", `attempt ${attempt.n} failed but the lease was lost; another worker owns the job`);
    }
  }

  await logTail;
  return { processed: true, jobId: job.id, status: result.status, attempts: job.attempts };
}

export interface WorkerLoopOptions extends WorkerDeps {
  pollMs?: number;
  shouldStop?: () => boolean;
  onIdle?: () => void;
  concurrency?: number;
}

async function workerLoop(options: WorkerLoopOptions, maintenance: boolean): Promise<void> {
  let lastReap = 0;
  let lastRetention = 0;
  while (!options.shouldStop?.()) {
    if (maintenance && Date.now() - lastReap > 30_000) {
      try {
        const reaped = await reapExpiredLeases(options.db);
        if (reaped.failed > 0 || reaped.requeued > 0) {
          console.log(JSON.stringify({ level: "INFO", msg: "reaped expired leases", ...reaped }));
        }
      } catch (error) {
        console.error(
          JSON.stringify({ level: "WARN", msg: "lease reaper failed", error: error instanceof Error ? error.message : String(error) }),
        );
      }
      lastReap = Date.now();
    }
    if (maintenance && Date.now() - lastRetention > 3_600_000) {
      try {
        const days = Number(process.env.GASBYTE_LOG_RETENTION_DAYS ?? 14);
        const deleted = await deleteLogsBefore(options.db, days);
        if (deleted > 0) {
          console.log(JSON.stringify({ level: "INFO", msg: "pruned job logs", deleted, retention_days: days }));
        }
      } catch (error) {
        console.error(
          JSON.stringify({ level: "WARN", msg: "log retention failed", error: error instanceof Error ? error.message : String(error) }),
        );
      }
      lastRetention = Date.now();
    }
    try {
      const result = await processNextJob(options);
      if (!result.processed) {
        options.onIdle?.();
        await sleep(options.pollMs ?? 1000);
      }
    } catch (error) {
      // A transient DB error must not kill the worker. Log and back off.
      console.error(
        JSON.stringify({ level: "ERROR", msg: "worker pass failed", error: error instanceof Error ? error.message : String(error) }),
      );
      await sleep(options.pollMs ?? 1000);
    }
  }
}

export async function runWorker(options: WorkerLoopOptions): Promise<void> {
  const requested = options.concurrency ?? Number(process.env.GASBYTE_WORKER_CONCURRENCY ?? 1);
  const concurrency = Math.max(1, Math.min(requested, 64));
  const loops = Array.from({ length: concurrency }, (_, index) => workerLoop(options, index === 0));
  await Promise.all(loops);
}
