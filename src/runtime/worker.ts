import type { Db } from "../db/client.ts";
import { appendLog, deleteLogsBefore } from "../db/repo.ts";
import {
  backoffSeconds,
  claimJob,
  finishAttempt,
  finishJob,
  heartbeat,
  isCancelRequested,
  markRunningWithStart,
  reapExpiredLeases,
  scheduleRetry,
  startAttempt,
  updateAttemptProgress,
} from "../db/queue.ts";
import type { SecretBox } from "../core/crypto.ts";
import type { BlobStore } from "./blob-store.ts";
import { classifyError, publicError } from "../core/errors.ts";
import { formatDuration } from "../core/duration.ts";
import { runSync, type AttemptResult } from "./engine.ts";
import { emitEventSafe } from "../db/event-repo.ts";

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
    await deps.db.transaction(async (client) => {
      if (await finishJob(client, job.id, "cancelled", undefined, job.attempts)) {
        await emitEventSafe(
          client,
          {
            type: "sync.cancelled",
            workspaceId: job.workspace_id,
            connectionId: job.connection_id,
            jobId: job.id,
            data: {
              connection: { id: job.connection_id },
              job: { id: job.id, trigger: job.trigger, attempts: job.attempts },
              reason: "cancel_requested",
            },
          },
          { savepoint: true },
        );
      }
    });
    return { processed: true, jobId: job.id, status: "cancelled" };
  }

  const attempt = await startAttempt(deps.db, job);
  const progress = { done: 0, total: null as number | null };

  let logTail: Promise<void> = Promise.resolve();
  const log = (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string): void => {
    if (deps.logToConsole !== false) {
      console.log(JSON.stringify({ level, job: job.id, attempt: attempt.n, msg: message.slice(0, 500) }));
    }
    logTail = logTail
      .then(() => appendLog(deps.db, job.id, attempt.n, level, message))
      .catch(() => undefined);
  };

  const started = await deps.db.transaction(async (client) => {
    const result = await markRunningWithStart(client, job.id, job.attempts);
    if (result.ok && result.firstStart) {
      await emitEventSafe(
        client,
        {
          type: "sync.started",
          workspaceId: job.workspace_id,
          connectionId: job.connection_id,
          jobId: job.id,
          data: {
            connection: { id: job.connection_id },
            job: {
              id: job.id,
              trigger: job.trigger,
              attempts: job.attempts,
              max_attempts: job.max_attempts,
            },
            attempt: { n: job.attempts },
          },
        },
        { savepoint: true },
      );
    }
    return result.ok;
  });
  if (!started) {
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
  let persistedDone = -1;
  let persistedTotal: number | null | undefined;
  const progressTimer = setInterval(() => {
    if (progress.done === persistedDone && progress.total === persistedTotal) return;
    persistedDone = progress.done;
    persistedTotal = progress.total;
    void updateAttemptProgress(deps.db, attempt.id, {
      records: progress.done,
      plannedRecords: progress.total,
    }).catch(() => undefined);
  }, 2_000);

  let result: AttemptResult;
  try {
    result = await runSync(
      {
        db: deps.db,
        secretBox: deps.secretBox,
        logger: log,
        batchSize: deps.batchSize,
        blobs: deps.blobs,
        onProgress: (next) => {
          progress.done = next.done;
          progress.total = next.total;
        },
      },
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
    clearInterval(progressTimer);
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

  const stats = { records: result.records, bytes: result.bytes, plannedRecords: progress.total };

  const durationMs = job.started_at === null ? null : Date.now() - new Date(job.started_at).getTime();
  const jobDuration = {
    duration_ms: durationMs,
    duration: durationMs === null ? null : formatDuration(durationMs),
  };

  if (result.status === "succeeded") {
    const finished = await deps.db.transaction(async (client) => {
      await finishAttempt(client, attempt.id, "succeeded", stats);
      if (!(await finishJob(client, job.id, "succeeded", undefined, job.attempts))) return false;
      await emitEventSafe(
        client,
        {
          type: "sync.succeeded",
          workspaceId: job.workspace_id,
          connectionId: job.connection_id,
          jobId: job.id,
          data: {
            connection: { id: job.connection_id },
            job: {
              id: job.id,
              trigger: job.trigger,
              attempts: job.attempts,
              max_attempts: job.max_attempts,
              ...jobDuration,
            },
            sync: {
              records: result.records,
              bytes: result.bytes,
              batches: result.batches,
              ...(durationMs === null ? {} : { duration_ms: durationMs }),
            },
            ...(result.transformations
              ? {
                  transforms: {
                    models: result.transformations.models,
                    succeeded: result.transformations.succeeded,
                    failed: result.transformations.failed,
                    skipped: result.transformations.skipped,
                  },
                }
              : {}),
            ...(result.quality
              ? {
                  quality: {
                    checks: result.quality.checks,
                    passed: result.quality.passed,
                    failed: result.quality.failed,
                    errors: result.quality.errors,
                  },
                }
              : {}),
          },
        },
        { savepoint: true },
      );
      return true;
    });
    if (finished) {
      log("INFO", `attempt ${attempt.n} succeeded`);
    } else {
      log("WARN", `attempt ${attempt.n} succeeded but the lease was lost; another worker owns the job`);
    }
  } else if (result.status === "cancelled") {
    const finished = await deps.db.transaction(async (client) => {
      await finishAttempt(client, attempt.id, "cancelled", stats, { class: "cancelled", message: "cancelled" });
      if (!(await finishJob(client, job.id, "cancelled", { class: "cancelled", message: "cancelled" }, job.attempts))) {
        return false;
      }
      await emitEventSafe(
        client,
        {
          type: "sync.cancelled",
          workspaceId: job.workspace_id,
          connectionId: job.connection_id,
          jobId: job.id,
          data: {
            connection: { id: job.connection_id },
            job: { id: job.id, trigger: job.trigger, attempts: job.attempts, ...jobDuration },
            sync: { records: result.records, bytes: result.bytes, batches: result.batches },
            reason: "cancelled",
          },
        },
        { savepoint: true },
      );
      return true;
    });
    if (finished) log("WARN", `attempt ${attempt.n} cancelled`);
  } else {
    const error = { class: result.errorClass ?? "platform", message: result.message ?? "unknown error" };
    const retryable = result.retryable === true && job.attempts < job.max_attempts;
    const delay = retryable ? backoffSeconds(job.attempts) : null;
    const reason = timedOut
      ? "timeout"
      : result.retryable !== true
        ? "non_retryable"
        : "max_attempts";
    const outcome = await deps.db.transaction(async (client) => {
      await finishAttempt(client, attempt.id, "failed", stats, error);
      if (retryable && delay !== null) {
        if (!(await scheduleRetry(client, job.id, error, delay, job.attempts))) return "lost" as const;
        await emitEventSafe(
          client,
          {
            type: "sync.retrying",
            workspaceId: job.workspace_id,
            connectionId: job.connection_id,
            jobId: job.id,
            data: {
              connection: { id: job.connection_id },
              job: { id: job.id, trigger: job.trigger, attempts: job.attempts, ...jobDuration },
              attempt: { n: job.attempts },
              error: { ...error, retryable: true },
              delay_seconds: delay,
              next_attempt_at: new Date(Date.now() + delay * 1_000).toISOString(),
            },
          },
          { savepoint: true },
        );
        return "retry" as const;
      }
      if (!(await finishJob(client, job.id, "failed", error, job.attempts))) return "lost" as const;
      await emitEventSafe(
        client,
        {
          type: "sync.failed",
          workspaceId: job.workspace_id,
          connectionId: job.connection_id,
          jobId: job.id,
          data: {
            connection: { id: job.connection_id },
            job: {
              id: job.id,
              trigger: job.trigger,
              attempts: job.attempts,
              max_attempts: job.max_attempts,
              ...jobDuration,
            },
            error: { ...error, reason, retryable: result.retryable === true },
            reason,
          },
        },
        { savepoint: true },
      );
      return "failed" as const;
    });
    if (outcome === "retry") {
      log("WARN", `attempt ${attempt.n} failed (${error.class}); retrying in ${delay}s`);
    } else if (outcome === "failed") {
      log("ERROR", `attempt ${attempt.n} failed permanently: ${error.message}`);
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
        const reaped = await options.db.transaction(async (client) => {
          const result = await reapExpiredLeases(client);
          for (const job of result.failedJobs) {
            await emitEventSafe(
              client,
              {
                type: "sync.failed",
                workspaceId: job.workspace_id,
                connectionId: job.connection_id,
                jobId: job.id,
                data: {
                  connection: { id: job.connection_id },
                  job: {
                    id: job.id,
                    trigger: job.trigger,
                    attempts: job.attempts,
                    max_attempts: job.max_attempts,
                  },
                  error: {
                    class: "platform",
                    message: "lease expired after maximum attempts",
                    reason: "lease_expired",
                    retryable: false,
                  },
                  reason: "lease_expired",
                },
              },
              { savepoint: true },
            );
          }
          for (const job of result.requeuedJobs) {
            await emitEventSafe(
              client,
              {
                type: "sync.retrying",
                workspaceId: job.workspace_id,
                connectionId: job.connection_id,
                jobId: job.id,
                data: {
                  connection: { id: job.connection_id },
                  job: { id: job.id, trigger: job.trigger, attempts: job.attempts },
                  attempt: { n: job.attempts },
                  error: {
                    class: "platform",
                    message: "lease expired",
                    reason: "lease_expired",
                    retryable: true,
                  },
                  delay_seconds: 5,
                  next_attempt_at: new Date(Date.now() + 5_000).toISOString(),
                },
              },
              { savepoint: true },
            );
          }
          return result;
        });
        if (reaped.failed > 0 || reaped.requeued > 0) {
          console.log(
            JSON.stringify({
              level: "INFO",
              msg: "reaped expired leases",
              failed: reaped.failed,
              requeued: reaped.requeued,
            }),
          );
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
