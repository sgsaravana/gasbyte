import type { Db } from "../db/client.ts";
import {
  appendLogs,
  deleteAuditBefore,
  deleteLogsBefore,
  deleteQualityResultsBefore,
  deleteTerminalJobsBefore,
  getConnectionBundle,
} from "../db/repo.ts";
import type { JobRow, LeaseFence } from "../db/repo.ts";
import {
  backoffSeconds,
  claimJob,
  finishAttempt,
  finishJob,
  heartbeatStatus,
  isCancelRequested,
  jobLeaseSeconds,
  markRunningWithStart,
  reapExpiredLeases,
  scheduleRetry,
  startAttempt,
  updateAttemptProgress,
} from "../db/queue.ts";
import type { SecretBox } from "../core/crypto.ts";
import type { BlobStore } from "./blob-store.ts";
import { ConnectorError, classifyError, isCancelled, publicError } from "../core/errors.ts";
import { formatDuration } from "../core/duration.ts";
import { resolveConnectionConfigs, runSync, type AttemptResult } from "./engine.ts";
import { runTransforms, type TransformRunSummary } from "./transforms.ts";
import { emitEventSafe, pruneEventHistory } from "../db/event-repo.ts";
import { deletePayloadTransformExecutionsBefore } from "../db/payload-transform-execution-repo.ts";
import { NOTIFY_CHANNELS } from "../db/notify.ts";
import { NotificationHub } from "./notification-hub.ts";

export interface WorkerDeps {
  db: Db;
  secretBox: SecretBox;
  batchSize?: number;
  blobs?: BlobStore;
  logToConsole?: boolean;
  notifications?: NotificationHub;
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

async function runTransformJob(
  deps: WorkerDeps,
  job: JobRow,
  signal: AbortSignal,
  log: (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string) => void,
): Promise<AttemptResult> {
  const bundle = await getConnectionBundle(deps.db, job.workspace_id, job.connection_id);
  if (!bundle) {
    throw new ConnectorError("config", `connection "${job.connection_id}" not found`);
  }
  const resolved = await resolveConnectionConfigs(
    { db: deps.db, secretBox: deps.secretBox },
    bundle,
  );
  const targets = job.transform_targets ?? [];
  log(
    "INFO",
    targets.length > 0
      ? `scheduled transform job targeting ${targets.join(", ")}`
      : "scheduled transform job targeting all enabled models",
  );
  let summary: TransformRunSummary;
  try {
    summary = await runTransforms(
      { db: deps.db },
      {
        workspaceId: job.workspace_id,
        connectionId: job.connection_id,
        jobId: job.id,
        trigger: job.trigger === "manual" ? "manual" : "schedule",
        ...(targets.length > 0 ? { targets } : {}),
        destinationConnector: bundle.destination.connector,
        destinationConfig: resolved.destinationConfig,
        signal,
        log,
      },
    );
  } catch (error) {
    if (isCancelled(error) || signal.aborted) {
      return { status: "cancelled", records: 0, bytes: 0, batches: 0 };
    }
    throw error;
  }
  log(
    summary.run?.status === "succeeded" ? "INFO" : "WARN",
    summary.run
      ? `scheduled transforms ${summary.run.status}: ${summary.succeeded} succeeded, ${summary.failed} failed, ${summary.skipped} skipped`
      : "scheduled transforms skipped: no enabled models",
  );
  const failed = summary.failed > 0 || summary.succeeded === 0;
  if (!failed) {
    return { status: "succeeded", records: 0, bytes: 0, batches: 0, transformations: summary };
  }
  return {
    status: "failed",
    records: 0,
    bytes: 0,
    batches: 0,
    errorClass: "destination",
    retryable: false,
    message:
      summary.run?.error_message ??
      (summary.models === 0 ? "no enabled transform models" : "scheduled transform run did not succeed"),
    transformations: summary,
  };
}

export async function processNextJob(deps: WorkerDeps): Promise<ProcessResult> {
  const job = await claimJob(deps.db);
  if (!job) return { processed: false };
  const leaseId = job.lease_id;
  if (!leaseId) throw new Error(`claimed job ${job.id} is missing a lease id`);
  const fence: LeaseFence = { jobId: job.id, attempt: job.attempts, leaseId };

  if (job.cancel_requested) {
    await deps.db.transaction(async (client) => {
      if (await finishJob(client, job.id, "cancelled", undefined, job.attempts, leaseId)) {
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
  const logBuffer: Array<{ level: string; message: string }> = [];
  let logTimer: ReturnType<typeof setTimeout> | null = null;
  const flushLogs = (): void => {
    if (logTimer !== null) {
      clearTimeout(logTimer);
      logTimer = null;
    }
    if (logBuffer.length === 0) return;
    const entries = logBuffer.splice(0, logBuffer.length);
    logTail = logTail
      .then(() => appendLogs(deps.db, job.id, attempt.n, entries))
      .catch(() => undefined);
  };
  const finishLogging = async (): Promise<void> => {
    flushLogs();
    await logTail;
  };
  const log = (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string): void => {
    if (deps.logToConsole !== false) {
      console.log(JSON.stringify({ level, job: job.id, attempt: attempt.n, msg: message.slice(0, 500) }));
    }
    logBuffer.push({ level, message });
    if (logBuffer.length >= 100) {
      flushLogs();
    } else if (logTimer === null) {
      logTimer = setTimeout(flushLogs, 250);
    }
  };

  const started = await deps.db.transaction(async (client) => {
    const result = await markRunningWithStart(client, job.id, job.attempts, leaseId);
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
    await finishAttempt(
      deps.db,
      attempt.id,
      "failed",
      { records: 0, bytes: 0 },
      { class: "platform", message: "lease lost before run" },
      fence,
    );
    await finishLogging();
    return { processed: true, jobId: job.id, status: "failed", attempts: job.attempts };
  }

  const controller = new AbortController();
  let leaseLost = false;
  const timeoutSeconds = Math.max(1, job.timeout_seconds ?? 86_400);
  let timedOut = false;
  const timeoutTimer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, Math.min(timeoutSeconds * 1000, 2_147_483_647));
  const heartbeatMs = Math.max(1_000, Math.min(15_000, Math.floor((jobLeaseSeconds() * 1_000) / 3)));
  const heartbeatTimer = setInterval(() => {
    void heartbeatStatus(deps.db, job.id, job.attempts, leaseId)
      .then((status) => {
        if (!status.held) {
          leaseLost = true;
          controller.abort();
          return;
        }
        if (status.cancelRequested) controller.abort();
      })
      .catch((error) => {
        leaseLost = true;
        controller.abort();
        console.error(
          JSON.stringify({
            level: "WARN",
            msg: "lease heartbeat failed",
            job: job.id,
            error: error instanceof Error ? error.message : String(error),
          }),
        );
      });
  }, heartbeatMs);
  let unsubscribeCancel: (() => void) | null = null;
  if (deps.notifications) {
    unsubscribeCancel = deps.notifications.on(NOTIFY_CHANNELS.cancel, (payload) => {
      if (payload === job.id) controller.abort();
    });
  }
  let persistedDone = -1;
  let persistedTotal: number | null | undefined;
  const tickTimer = setInterval(() => {
    if (progress.done !== persistedDone || progress.total !== persistedTotal) {
      persistedDone = progress.done;
      persistedTotal = progress.total;
      void updateAttemptProgress(
        deps.db,
        attempt.id,
        {
          records: progress.done,
          plannedRecords: progress.total,
        },
        fence,
      ).catch(() => undefined);
    }
    if (!deps.notifications) {
      void isCancelRequested(deps.db, job.id)
        .then((requested) => {
          if (requested) controller.abort();
        })
        .catch(() => undefined);
    }
  }, 2_000);

  let result: AttemptResult;
  try {
    await isCancelRequested(deps.db, job.id)
      .then((requested) => {
        if (requested) controller.abort();
      })
      .catch(() => undefined);
    if (job.kind === "transform") {
      result = await runTransformJob(deps, job, controller.signal, log);
    } else {
      result = await runSync(
        {
          db: deps.db,
          secretBox: deps.secretBox,
          logger: log,
          batchSize: deps.batchSize,
          blobs: deps.blobs,
          fence,
          onProgress: (next) => {
            progress.done = next.done;
            progress.total = next.total;
          },
        },
        job,
        controller.signal,
      );
    }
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
    clearInterval(tickTimer);
    unsubscribeCancel?.();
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

  if (leaseLost) {
    log("WARN", `lease lost during attempt ${attempt.n}; skipping terminal write`);
  } else if (result.status === "succeeded") {
    const finished = await deps.db.transaction(async (client) => {
      await finishAttempt(client, attempt.id, "succeeded", stats, undefined, fence);
      if (!(await finishJob(client, job.id, "succeeded", undefined, job.attempts, leaseId))) return false;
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
      await finishAttempt(
        client,
        attempt.id,
        "cancelled",
        stats,
        { class: "cancelled", message: "cancelled" },
        fence,
      );
      if (
        !(await finishJob(
          client,
          job.id,
          "cancelled",
          { class: "cancelled", message: "cancelled" },
          job.attempts,
          leaseId,
        ))
      ) {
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
    if (finished) {
      log("WARN", `attempt ${attempt.n} cancelled`);
    } else {
      log("WARN", `attempt ${attempt.n} cancelled but the lease was lost; another worker owns the job`);
    }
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
      await finishAttempt(client, attempt.id, "failed", stats, error, fence);
      if (retryable && delay !== null) {
        if (!(await scheduleRetry(client, job.id, error, delay, job.attempts, leaseId))) {
          return "lost" as const;
        }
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
      if (!(await finishJob(client, job.id, "failed", error, job.attempts, leaseId))) {
        return "lost" as const;
      }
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

  await finishLogging();
  return { processed: true, jobId: job.id, status: result.status, attempts: job.attempts };
}

export interface WorkerLoopOptions extends WorkerDeps {
  pollMs?: number;
  shouldStop?: () => boolean;
  onIdle?: () => void;
  concurrency?: number;
}

function envIntervalMs(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

async function reapAndEmit(options: WorkerLoopOptions): Promise<void> {
  try {
    const reaped = await options.db.transaction(async (client) => {
      const lock = await client.query<{ locked: boolean }>(
        "select pg_try_advisory_xact_lock(hashtext('gasbyte.reaper')) as locked",
      );
      if (!lock.rows[0]?.locked) return null;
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
      for (const job of result.cancelledJobs) {
        await emitEventSafe(
          client,
          {
            type: "sync.cancelled",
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
              reason: "cancel_requested",
            },
          },
          { savepoint: true },
        );
      }
      return result;
    });
    if (!reaped) return;
    if (reaped.failed > 0 || reaped.requeued > 0 || reaped.cancelled > 0) {
      console.log(
        JSON.stringify({
          level: "INFO",
          msg: "reaped expired leases",
          failed: reaped.failed,
          requeued: reaped.requeued,
          cancelled: reaped.cancelled,
        }),
      );
    }
  } catch (error) {
    console.error(
      JSON.stringify({
        level: "WARN",
        msg: "lease reaper failed",
        error: error instanceof Error ? error.message : String(error),
      }),
    );
  }
}

function retentionDays(fallback: number, ...names: string[]): number {
  const name = names.find((candidate) => {
    const raw = process.env[candidate];
    return raw !== undefined && raw.trim() !== "";
  });
  if (!name) return fallback;
  const value = Number(process.env[name]);
  return Number.isFinite(value) ? value : fallback;
}

interface RetentionDays {
  logs: number;
  jobs: number;
  qualityResults: number;
  audit: number;
  events: number;
  transformExecutions: number;
}

interface RetentionCounts {
  logs: number;
  jobs: number;
  qualityResults: number;
  audit: number;
  eventDeliveries: number;
  events: number;
  transformExecutions: number;
}

async function runRetention(options: WorkerLoopOptions): Promise<void> {
  try {
    const days: RetentionDays = {
      logs: retentionDays(14, "GASBYTE_LOG_RETENTION_DAYS"),
      jobs: retentionDays(90, "GASBYTE_JOB_RETENTION_DAYS"),
      qualityResults: retentionDays(
        90,
        "GASBYTE_QUALITY_RETENTION_DAYS",
        "GASBYTE_QUALITY_RESULTS_RETENTION_DAYS",
        "GASBYTE_QUALITY_RESULT_RETENTION_DAYS",
      ),
      audit: retentionDays(365, "GASBYTE_AUDIT_RETENTION_DAYS"),
      events: retentionDays(30, "GASBYTE_EVENT_RETENTION_DAYS"),
      transformExecutions: retentionDays(
        30,
        "GASBYTE_TRANSFORM_EXECUTION_RETENTION_DAYS",
      ),
    };
    const counts = await options.db.transaction(async (client): Promise<RetentionCounts | null> => {
      const lock = await client.query<{ locked: boolean }>(
        "select pg_try_advisory_xact_lock(hashtext('gasbyte.retention')) as locked",
      );
      if (!lock.rows[0]?.locked) return null;
      const logs = await deleteLogsBefore(client, days.logs);
      const jobs = await deleteTerminalJobsBefore(client, days.jobs);
      const qualityResults = await deleteQualityResultsBefore(client, days.qualityResults);
      const audit = await deleteAuditBefore(client, days.audit);
      const events = await pruneEventHistory(client, days.events);
      const transformExecutions = await deletePayloadTransformExecutionsBefore(
        client,
        days.transformExecutions,
      );
      return {
        logs,
        jobs,
        qualityResults,
        audit,
        eventDeliveries: events.deliveries,
        events: events.events,
        transformExecutions,
      };
    });
    if (counts && Object.values(counts).some((count) => count > 0)) {
      console.log(
        JSON.stringify({
          level: "INFO",
          msg: "retention pass pruned expired data",
          ...counts,
          retention_days: days,
        }),
      );
    }
  } catch (error) {
    console.error(
      JSON.stringify({
        level: "WARN",
        msg: "retention pass failed",
        error: error instanceof Error ? error.message : String(error),
      }),
    );
  }
}

async function maintenanceLoop(options: WorkerLoopOptions): Promise<void> {
  const reapInterval = envIntervalMs("GASBYTE_REAPER_INTERVAL_MS", 30_000);
  const retentionInterval = envIntervalMs(
    "GASBYTE_RETENTION_INTERVAL_MS",
    envIntervalMs("GASBYTE_LOG_RETENTION_INTERVAL_MS", 3_600_000),
  );
  let lastReap = 0;
  let lastRetention = 0;
  while (!options.shouldStop?.()) {
    if (Date.now() - lastReap >= reapInterval) {
      await reapAndEmit(options);
      lastReap = Date.now();
    }
    if (!options.shouldStop?.() && Date.now() - lastRetention >= retentionInterval) {
      await runRetention(options);
      lastRetention = Date.now();
    }
    if (options.shouldStop?.()) break;
    const nextDue = Math.min(lastReap + reapInterval, lastRetention + retentionInterval);
    const wait = Math.max(10, Math.min(1000, nextDue - Date.now()));
    await sleep(wait);
  }
}

export async function nextPendingJobWaitMs(db: Db, fallbackMs: number): Promise<number> {
  const cap = Math.max(1, fallbackMs);
  const row = await db.query<{ next_visible_at: Date | null }>(
    "select min(visible_at) as next_visible_at from jobs where status = 'pending'",
  );
  const nextVisibleAt = row.rows[0]?.next_visible_at;
  if (!nextVisibleAt) return cap;
  const diff = new Date(nextVisibleAt).getTime() - Date.now();
  if (diff <= 0) return Math.min(cap, 50);
  return Math.min(cap, Math.max(1, diff));
}

async function workerLoop(options: WorkerLoopOptions, fallbackMs: number): Promise<void> {
  while (!options.shouldStop?.()) {
    try {
      const snapshot = options.notifications?.snapshot(NOTIFY_CHANNELS.jobs) ?? 0;
      const result = await processNextJob(options);
      if (!result.processed) {
        options.onIdle?.();
        if (options.notifications) {
          const waitMs = await nextPendingJobWaitMs(options.db, fallbackMs).catch(() => fallbackMs);
          await options.notifications.waitForChange(NOTIFY_CHANNELS.jobs, snapshot, waitMs);
        } else {
          await sleep(fallbackMs);
        }
      }
    } catch (error) {
      // A transient DB error must not kill the worker. Log and back off.
      console.error(
        JSON.stringify({
          level: "ERROR",
          msg: "worker pass failed",
          error: error instanceof Error ? error.message : String(error),
        }),
      );
      await sleep(fallbackMs);
    }
  }
}

export async function runWorker(options: WorkerLoopOptions): Promise<void> {
  const ownedHub = options.notifications ? null : new NotificationHub(options.db);
  const hub = options.notifications ?? ownedHub!;
  await hub.ready().catch(() => undefined);
  const fallbackMs = Math.max(
    1,
    options.pollMs ?? envIntervalMs("GASBYTE_WORKER_POLL_MS", 30_000),
  );
  const loopOptions: WorkerLoopOptions = options.notifications ? options : { ...options, notifications: hub };
  try {
    const requested = options.concurrency ?? Number(process.env.GASBYTE_WORKER_CONCURRENCY ?? 1);
    const concurrency = Math.max(1, Math.min(requested, 64));
    const loops = [
      ...Array.from({ length: concurrency }, () => workerLoop(loopOptions, fallbackMs)),
      maintenanceLoop(loopOptions),
    ];
    await Promise.all(loops);
  } finally {
    if (ownedHub) await ownedHub.close();
  }
}
