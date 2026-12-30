import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { AttemptRow, JobRow, JobStream, LeaseFence } from "./repo.ts";
import { emitEventSafe, type Queryable } from "./event-repo.ts";
import { NOTIFY_CHANNELS, notify } from "./notify.ts";

/** Default worker job lease duration in seconds. */
export const LEASE_SECONDS = 90;
const MAX_LEASE_SECONDS = 86_400;
export const MAX_ATTEMPTS = 10;

/** Parse `GASBYTE_JOB_LEASE_SECONDS`, falling back to the default on invalid values. */
export function jobLeaseSeconds(raw: string | undefined = process.env.GASBYTE_JOB_LEASE_SECONDS): number {
  if (raw === undefined || raw.trim() === "") return LEASE_SECONDS;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) return LEASE_SECONDS;
  return Math.min(Math.max(Math.floor(value), 1), MAX_LEASE_SECONDS);
}

export interface JobWithConnection extends JobRow {
  connection_name: string;
  /** Records committed by the latest attempt. */
  progress_done: number | null;
  /** Records the latest attempt expects to read; null when unknown. */
  progress_total: number | null;
  attempt_number: number | null;
  attempt_status: AttemptRow["status"] | null;
  /** Connection schedule type when the row was read: "manual" | "interval" | "cron". */
  schedule_type: "manual" | "interval" | "cron" | null;
  /** When the latest attempt started; null when no attempt has run yet. */
  attempt_started_at: Date | null;
}

export interface EnqueueOptions {
  priority?: number;
  maxQueueDepth?: number;
  streams?: JobStream[];
}

function defaultPriority(trigger: "manual" | "schedule" | "retry"): number {
  if (trigger === "retry") return 20;
  if (trigger === "manual") return 10;
  return 0;
}

export async function enqueueJobInTransaction(
  client: Queryable,
  workspaceId: string,
  connectionId: string,
  trigger: "manual" | "schedule" | "retry" = "manual",
  options: EnqueueOptions = {},
): Promise<{ job: JobRow; existing: boolean }> {
  const configuredDepth = Number(process.env.GASBYTE_MAX_QUEUE_DEPTH ?? 1000);
  const maxQueueDepth =
    options.maxQueueDepth ??
    (Number.isFinite(configuredDepth) && configuredDepth > 0 ? configuredDepth : 1000);
  const priority = options.priority ?? defaultPriority(trigger);

  // Serialize active-job decisions per connection while the bounded depth query caps scan cost.
  await client.query(
    "select pg_advisory_xact_lock(hashtext('gasbyte.queue'), hashtext($1::text))",
    [connectionId],
  );
  const existing = await client.query<JobRow>(
    `select * from jobs
     where connection_id = $1 and kind = 'sync' and status in ('pending', 'claimed', 'running')
     order by created_at desc limit 1`,
    [connectionId],
  );
  if (existing.rows[0]) return { job: existing.rows[0], existing: true };

  const pending = await client.query<{ n: number }>(
    "select count(*)::int as n from (select 1 from jobs where status = 'pending' limit $1) pending",
    [maxQueueDepth],
  );
  if (pending.rows[0]!.n >= maxQueueDepth) {
    throw new Error(`queue is full: ${pending.rows[0]!.n} pending jobs (limit ${maxQueueDepth})`);
  }

   const job = await client.query<JobRow>(
     `insert into jobs (id, workspace_id, connection_id, kind, trigger, status, max_attempts, priority, streams)
      values ($1, $2, $3, 'sync', $4, 'pending', $5, $6, $7::jsonb) returning *`,
    [
      randomUUID(),
      workspaceId,
      connectionId,
      trigger,
      MAX_ATTEMPTS,
      priority,
      options.streams ? JSON.stringify(options.streams) : null,
    ],
  );
  const created = job.rows[0]!;
  await emitEventSafe(
    client,
    {
      type: "sync.queued",
      workspaceId,
      connectionId,
      jobId: created.id,
      data: {
        connection: { id: connectionId },
        job: { id: created.id, trigger, priority },
      },
    },
    { savepoint: true },
  );
  await notify(client, NOTIFY_CHANNELS.jobs);
  return { job: created, existing: false };
}

 export async function enqueueJob(
   db: Db,
   workspaceId: string,
   connectionId: string,
   trigger: "manual" | "schedule" | "retry" = "manual",
   options: EnqueueOptions = {},
 ): Promise<{ job: JobRow; existing: boolean }> {
   return db.transaction((client) =>
     enqueueJobInTransaction(client, workspaceId, connectionId, trigger, options),
   );
 }

 /**
  * Queue a post-load SQL transform job for one connection. Multiple due models merge into
  * one pending transform job. A running sync/transform job for the same connection still
  * serializes execution through the queue's one-active-per-connection constraint.
  */
 export async function enqueueTransformJob(
   db: Db,
   workspaceId: string,
   connectionId: string,
   targets: string[],
   trigger: "schedule" | "manual" = "schedule",
   options: { priority?: number; maxQueueDepth?: number } = {},
 ): Promise<{ job: JobRow; existing: boolean }> {
   const normalized = [...new Set(targets.filter(Boolean))].sort();
   if (normalized.length === 0) throw new Error("transform job requires at least one target model");
   return db.transaction(async (client) => {
     const configuredDepth = Number(process.env.GASBYTE_MAX_QUEUE_DEPTH ?? 1000);
     const maxQueueDepth =
       options.maxQueueDepth ??
       (Number.isFinite(configuredDepth) && configuredDepth > 0 ? configuredDepth : 1000);
     const priority = options.priority ?? defaultPriority(trigger);
     await client.query(
       "select pg_advisory_xact_lock(hashtext('gasbyte.queue'), hashtext($1::text))",
       [connectionId],
     );

     const pending = await client.query<JobRow>(
       `select * from jobs
        where connection_id = $1 and kind = 'transform' and status = 'pending'
        order by created_at desc limit 1
        for update`,
       [connectionId],
     );
     const existingPending = pending.rows[0];
     if (existingPending) {
       const merged = [
         ...new Set([...(existingPending.transform_targets ?? []), ...normalized]),
       ].sort();
       if (merged.length === (existingPending.transform_targets ?? []).length) {
         return { job: existingPending, existing: true };
       }
       const updated = await client.query<JobRow>(
         "update jobs set transform_targets = $2 where id = $1 returning *",
         [existingPending.id, merged],
       );
       await notify(client, NOTIFY_CHANNELS.jobs);
       return { job: updated.rows[0]!, existing: true };
     }

     const active = await client.query<JobRow>(
       `select * from jobs
        where connection_id = $1 and kind = 'transform' and status in ('claimed', 'running')
        order by created_at desc limit 1`,
       [connectionId],
     );
     const activeJob = active.rows[0];
     if (activeJob && normalized.every((target) => (activeJob.transform_targets ?? []).includes(target))) {
       return { job: activeJob, existing: true };
     }

     const pendingCount = await client.query<{ n: number }>(
       "select count(*)::int as n from (select 1 from jobs where status = 'pending' limit $1) pending",
       [maxQueueDepth],
     );
     if (pendingCount.rows[0]!.n >= maxQueueDepth) {
       throw new Error(`queue is full: ${pendingCount.rows[0]!.n} pending jobs (limit ${maxQueueDepth})`);
     }

     const created = await client.query<JobRow>(
       `insert into jobs
          (id, workspace_id, connection_id, kind, trigger, status, max_attempts, priority, transform_targets)
        values ($1, $2, $3, 'transform', $4, 'pending', $5, $6, $7)
        returning *`,
       [randomUUID(), workspaceId, connectionId, trigger, MAX_ATTEMPTS, priority, normalized],
     );
     await notify(client, NOTIFY_CHANNELS.jobs);
     return { job: created.rows[0]!, existing: false };
   });
 }

export async function claimJob(db: Db): Promise<JobRow | null> {
  try {
    const leaseSeconds = jobLeaseSeconds();
    const result = await db.query<JobRow>(
      `with candidate as (
         select id from jobs
         where status = 'pending' and visible_at <= now()
         order by priority desc, visible_at, id
         for update skip locked
         limit 1
       )
       update jobs
       set status = 'claimed',
           attempts = attempts + 1,
           lease_id = gen_random_uuid(),
           lease_expires_at = now() + make_interval(secs => $1::double precision),
           started_at = coalesce(started_at, now())
       where id = (select id from candidate)
       returning *`,
      [leaseSeconds],
    );
    const claimed = result.rows[0] ?? null;
    if (claimed) await notify(db, NOTIFY_CHANNELS.jobUpdates, claimed.id);
    return claimed;
  } catch (error) {
    // Another worker won the connection's single active slot.
    if (errorCode(error) === "23505") return null;
    throw error;
  }
}

export interface MarkRunningResult {
  ok: boolean;
  firstStart: boolean;
}

export async function markRunningWithStart(
  db: Queryable,
  jobId: string,
  expectedAttempt?: number,
  leaseId?: string,
): Promise<MarkRunningResult> {
  const result = await db.query<JobRow & { was_start_notified: boolean }>(
    `with target as (
       select id, start_notified from jobs
       where id = $1 and status = 'claimed'
         and ($2::int is null or attempts = $2)
         and ($3::uuid is null or lease_id = $3::uuid)
       for update
     )
     update jobs
     set status = 'running', start_notified = true
     from target
     where jobs.id = target.id
     returning jobs.*, target.start_notified as was_start_notified`,
    [jobId, expectedAttempt ?? null, leaseId ?? null],
  );
  const row = result.rows[0];
  if (row) await notify(db, NOTIFY_CHANNELS.jobUpdates, jobId);
  return { ok: row !== undefined, firstStart: row !== undefined && !row.was_start_notified };
}

export async function markRunning(
  db: Queryable,
  jobId: string,
  expectedAttempt?: number,
  leaseId?: string,
): Promise<boolean> {
  return (await markRunningWithStart(db, jobId, expectedAttempt, leaseId)).ok;
}

export interface HeartbeatStatus {
  held: boolean;
  cancelRequested: boolean;
}

export async function heartbeatStatus(
  db: Db,
  jobId: string,
  expectedAttempt?: number,
  leaseId?: string,
): Promise<HeartbeatStatus> {
  const leaseSeconds = jobLeaseSeconds();
  const result = await db.query<{ cancel_requested: boolean }>(
    `update jobs set lease_expires_at = now() + make_interval(secs => $4::double precision)
     where id = $1
       and status in ('claimed', 'running')
       and ($2::int is null or attempts = $2)
       and ($3::uuid is null or lease_id = $3::uuid)
     returning cancel_requested`,
    [jobId, expectedAttempt ?? null, leaseId ?? null, leaseSeconds],
  );
  const row = result.rows[0];
  return { held: row !== undefined, cancelRequested: row?.cancel_requested ?? false };
}

export async function heartbeat(
  db: Db,
  jobId: string,
  expectedAttempt?: number,
  leaseId?: string,
): Promise<boolean> {
  return (await heartbeatStatus(db, jobId, expectedAttempt, leaseId)).held;
}

export async function isCancelRequested(db: Db, jobId: string): Promise<boolean> {
  const row = await db.query<{ cancel_requested: boolean }>("select cancel_requested from jobs where id = $1", [jobId]);
  return row.rows[0]?.cancel_requested ?? false;
}

export async function requestCancel(db: Db, workspaceId: string, jobId: string): Promise<boolean> {
  return db.transaction(async (client) => {
    const pending = await client.query<JobRow>(
      `update jobs
       set status = 'cancelled', finished_at = now(), error_class = 'cancelled',
           error_message = 'cancelled', cancel_requested = true,
           lease_expires_at = null, lease_id = null
       where id = $1 and workspace_id = $2 and status = 'pending'
       returning *`,
      [jobId, workspaceId],
    );
    const job = pending.rows[0];
    if (job) {
      await emitEventSafe(
        client,
        {
          type: "sync.cancelled",
          workspaceId,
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
      await notify(client, NOTIFY_CHANNELS.jobUpdates, jobId);
      return true;
    }
    const active = await client.query(
      `update jobs set cancel_requested = true
       where id = $1 and workspace_id = $2 and status in ('claimed', 'running')`,
      [jobId, workspaceId],
    );
    if ((active.rowCount ?? 0) === 0) return false;
    await notify(client, NOTIFY_CHANNELS.cancel, jobId);
    await notify(client, NOTIFY_CHANNELS.jobUpdates, jobId);
    return true;
  });
}

export async function finishJob(
  db: Queryable,
  jobId: string,
  status: "succeeded" | "failed" | "cancelled",
  error?: { class: string; message: string },
  expectedAttempt?: number,
  leaseId?: string,
): Promise<boolean> {
  const result = await db.query(
    `update jobs
     set status = $2, finished_at = now(), lease_expires_at = null, lease_id = null,
         error_class = $3, error_message = $4
     where id = $1
       and ($5::int is null or (attempts = $5 and status in ('claimed', 'running')))
       and ($6::uuid is null or (lease_id = $6::uuid and status in ('claimed', 'running')))`,
    [
      jobId,
      status,
      error?.class ?? null,
      error?.message ?? null,
      expectedAttempt ?? null,
      leaseId ?? null,
    ],
  );
  const updated = (result.rowCount ?? 0) > 0;
  if (updated) await notify(db, NOTIFY_CHANNELS.jobUpdates, jobId);
  return updated;
}

export async function scheduleRetry(
  db: Queryable,
  jobId: string,
  error: { class: string; message: string },
  delaySeconds: number,
  expectedAttempt?: number,
  leaseId?: string,
): Promise<boolean> {
  const result = await db.query(
    `update jobs
     set status = 'pending', visible_at = now() + ($2 || ' seconds')::interval,
         lease_expires_at = null, lease_id = null, error_class = $3, error_message = $4
     where id = $1
       and ($5::int is null or (attempts = $5 and status in ('claimed', 'running')))
       and ($6::uuid is null or (lease_id = $6::uuid and status in ('claimed', 'running')))`,
    [
      jobId,
      String(Math.max(1, Math.round(delaySeconds))),
      error.class,
      error.message,
      expectedAttempt ?? null,
      leaseId ?? null,
    ],
  );
  const updated = (result.rowCount ?? 0) > 0;
  if (updated) {
    await notify(db, NOTIFY_CHANNELS.jobs);
    await notify(db, NOTIFY_CHANNELS.jobUpdates, jobId);
  }
  return updated;
}

export async function getJob(db: Db, workspaceId: string, jobId: string): Promise<JobWithConnection | null> {
  const row = await db.query<JobWithConnection>(
    `select j.*, c.name as connection_name,
       c.schedule->>'type' as schedule_type,
       a.records::double precision as progress_done,
       a.planned_records::double precision as progress_total,
       a.n as attempt_number,
       a.status as attempt_status,
       a.started_at as attempt_started_at
     from jobs j
     join connections c on c.id = j.connection_id
     left join lateral (
       select n, status, records, planned_records, started_at
       from attempts
       where job_id = j.id
       order by n desc
       limit 1
     ) a on true
     where j.workspace_id = $1 and j.id = $2`,
    [workspaceId, jobId],
  );
  return row.rows[0] ?? null;
}

export interface JobAttempt {
  n: number;
  status: AttemptRow["status"];
  started_at: Date;
  finished_at: Date | null;
  records: number;
  bytes: number;
  error_class: string | null;
  error_message: string | null;
}

/** Full attempt history, including the errors a later cancellation overwrote on the job row. */
export async function listAttempts(db: Db, jobId: string): Promise<JobAttempt[]> {
  const rows = await db.query<JobAttempt>(
    `select n, status, started_at, finished_at,
            records::double precision as records,
            bytes::double precision as bytes,
            error_class, error_message
     from attempts
     where job_id = $1
     order by n`,
    [jobId],
  );
  return rows.rows;
}

export interface JobPage {
  jobs: JobWithConnection[];
  total: number;
}

export async function listJobs(
  db: Db,
  workspaceId: string,
  options: { connectionId?: string; limit?: number; offset?: number } = {},
): Promise<JobPage> {
  const limit = Math.min(Math.max(options.limit ?? 50, 1), 200);
  const offset = Math.max(options.offset ?? 0, 0);
  const [rows, total] = await Promise.all([
    db.query<JobWithConnection>(
      `select j.*, c.name as connection_name,
         c.schedule->>'type' as schedule_type,
         a.records::double precision as progress_done,
         a.planned_records::double precision as progress_total,
         a.n as attempt_number,
         a.status as attempt_status,
         a.started_at as attempt_started_at
       from jobs j
       join connections c on c.id = j.connection_id
       left join lateral (
         select n, status, records, planned_records, started_at
         from attempts
         where job_id = j.id
         order by n desc
         limit 1
       ) a on true
       where j.workspace_id = $1 and ($2::uuid is null or j.connection_id = $2::uuid)
       order by j.created_at desc, j.id desc
       limit $3 offset $4`,
      [workspaceId, options.connectionId ?? null, limit, offset],
    ),
    db.query<{ total: number }>(
      `select count(*)::int as total from jobs
       where workspace_id = $1 and ($2::uuid is null or connection_id = $2::uuid)`,
      [workspaceId, options.connectionId ?? null],
    ),
  ]);
  return { jobs: rows.rows, total: total.rows[0]?.total ?? 0 };
}

export const JOB_STATS_RANGES = {
  "1h": { minutes: 60, bucketMinutes: 5 },
  "6h": { minutes: 360, bucketMinutes: 30 },
  "24h": { minutes: 1440, bucketMinutes: 60 },
  "7d": { minutes: 10_080, bucketMinutes: 360 },
  "30d": { minutes: 43_200, bucketMinutes: 1440 },
} as const;

export type JobStatsRange = keyof typeof JOB_STATS_RANGES;

export interface JobStatsBucket {
  start: string;
  succeeded: number;
  failed: number;
  cancelled: number;
  active: number;
}

export interface JobStats {
  range: JobStatsRange;
  since: string;
  until: string;
  totals: { total: number; succeeded: number; failed: number; cancelled: number; active: number };
  buckets: JobStatsBucket[];
}

export async function jobStats(db: Db, workspaceId: string, range: JobStatsRange): Promise<JobStats> {
  const spec = JOB_STATS_RANGES[range];
  const until = new Date();
  const since = new Date(until.getTime() - spec.minutes * 60_000);
  const rows = await db.query<{
    bucket_start: Date;
    total: number;
    succeeded: number;
    failed: number;
    cancelled: number;
    active: number;
  }>(
    `select date_bin($3::interval, j.created_at, $2::timestamptz) as bucket_start,
       count(*)::int as total,
       (count(*) filter (where j.status = 'succeeded'))::int as succeeded,
       (count(*) filter (where j.status = 'failed'))::int as failed,
       (count(*) filter (where j.status = 'cancelled'))::int as cancelled,
       (count(*) filter (where j.status in ('pending', 'claimed', 'running')))::int as active
     from jobs j
     where j.workspace_id = $1 and j.created_at >= $2 and j.created_at < $4
     group by bucket_start
     order by bucket_start`,
    [workspaceId, since, `${spec.bucketMinutes} minutes`, until],
  );

  const byStart = new Map(rows.rows.map((row) => [new Date(row.bucket_start).toISOString(), row]));
  const bucketCount = Math.ceil(spec.minutes / spec.bucketMinutes);
  const buckets: JobStatsBucket[] = [];
  const totals = { total: 0, succeeded: 0, failed: 0, cancelled: 0, active: 0 };
  for (let index = 0; index < bucketCount; index += 1) {
    const start = new Date(since.getTime() + index * spec.bucketMinutes * 60_000);
    const key = start.toISOString();
    const row = byStart.get(key);
    const bucket: JobStatsBucket = {
      start: key,
      succeeded: row?.succeeded ?? 0,
      failed: row?.failed ?? 0,
      cancelled: row?.cancelled ?? 0,
      active: row?.active ?? 0,
    };
    buckets.push(bucket);
    totals.succeeded += bucket.succeeded;
    totals.failed += bucket.failed;
    totals.cancelled += bucket.cancelled;
    totals.active += bucket.active;
  }
  totals.total = totals.succeeded + totals.failed + totals.cancelled + totals.active;
  return { range, since: since.toISOString(), until: until.toISOString(), totals, buckets };
}

export async function startAttempt(db: Db, job: JobRow): Promise<AttemptRow> {
  const row = await db.query<AttemptRow>(
    `insert into attempts (id, job_id, n, status) values ($1, $2, $3, 'running')
     on conflict (job_id, n) do update set started_at = now(), status = 'running'
     returning *`,
    [randomUUID(), job.id, job.attempts],
  );
  return row.rows[0]!;
}

export async function finishAttempt(
  db: Queryable,
  attemptId: string,
  status: "succeeded" | "failed" | "cancelled",
  stats: { records: number; bytes: number; plannedRecords?: number | null },
  error?: { class: string; message: string },
  fence?: LeaseFence | string,
): Promise<void> {
  if (fence === undefined) {
    await db.query(
      `update attempts
       set status = $2, finished_at = now(), records = $3, bytes = $4,
           planned_records = coalesce($7, planned_records), error_class = $5, error_message = $6
       where id = $1`,
      [
        attemptId,
        status,
        stats.records,
        stats.bytes,
        error?.class ?? null,
        error?.message ?? null,
        stats.plannedRecords ?? null,
      ],
    );
    return;
  }
  const leaseId = typeof fence === "string" ? fence : fence.leaseId;
  const jobId = typeof fence === "string" ? null : fence.jobId;
  const attempt = typeof fence === "string" ? null : fence.attempt;
  await db.query(
    `update attempts a
     set status = $2, finished_at = now(), records = $3, bytes = $4,
         planned_records = coalesce($7, planned_records), error_class = $5, error_message = $6
     where a.id = $1 and a.status = 'running'
       and exists (
         select 1 from jobs j
         where j.id = a.job_id
           and j.status in ('claimed', 'running')
           and j.lease_id = $8::uuid
           and ($9::uuid is null or j.id = $9::uuid)
           and ($10::int is null or (j.attempts = $10::int and a.n = $10::int))
       )`,
    [
      attemptId,
      status,
      stats.records,
      stats.bytes,
      error?.class ?? null,
      error?.message ?? null,
      stats.plannedRecords ?? null,
      leaseId,
      jobId,
      attempt,
    ],
  );
}

/** Persist live counters without changing the attempt's terminal status. */
export async function updateAttemptProgress(
  db: Queryable,
  attemptId: string,
  progress: { records: number; plannedRecords: number | null },
  fence?: LeaseFence | string,
): Promise<void> {
  if (fence === undefined) {
    const result = await db.query<{ job_id: string }>(
      `update attempts a set records = $2, planned_records = $3
       from jobs j
       where a.id = $1 and a.status = 'running' and j.id = a.job_id
       returning j.id as job_id`,
      [attemptId, progress.records, progress.plannedRecords],
    );
    if ((result.rowCount ?? 0) > 0) {
      await notify(db, NOTIFY_CHANNELS.jobUpdates, result.rows[0]?.job_id ?? undefined);
    }
    return;
  }
  const leaseId = typeof fence === "string" ? fence : fence.leaseId;
  const jobId = typeof fence === "string" ? null : fence.jobId;
  const attempt = typeof fence === "string" ? null : fence.attempt;
  const result = await db.query<{ job_id: string }>(
    `update attempts a
     set records = $2, planned_records = $3
     where a.id = $1 and a.status = 'running'
       and exists (
         select 1 from jobs j
         where j.id = a.job_id
           and j.status in ('claimed', 'running')
           and j.lease_id = $4::uuid
           and j.lease_expires_at > now()
           and ($5::uuid is null or j.id = $5::uuid)
           and ($6::int is null or (j.attempts = $6::int and a.n = $6::int))
       )
     returning a.job_id`,
    [attemptId, progress.records, progress.plannedRecords, leaseId, jobId, attempt],
  );
  if ((result.rowCount ?? 0) > 0) {
    await notify(db, NOTIFY_CHANNELS.jobUpdates, result.rows[0]?.job_id ?? undefined);
  }
}

export interface ReapedLeases {
  failed: number;
  requeued: number;
  cancelled: number;
  failedJobs: JobRow[];
  requeuedJobs: JobRow[];
  cancelledJobs: JobRow[];
}

export async function reapExpiredLeases(db: Queryable): Promise<ReapedLeases> {
  const result = await db.query<JobRow>(
    `with expired as (
       select id from jobs
       where status in ('claimed', 'running') and lease_expires_at < now()
       for update
     ),
     updated as (
       update jobs j
       set status = case
             when j.cancel_requested then 'cancelled'
             when j.attempts >= j.max_attempts then 'failed'
             else 'pending'
           end,
           finished_at = case
             when j.cancel_requested or j.attempts >= j.max_attempts then now()
             else j.finished_at
           end,
           error_class = case
             when j.cancel_requested then 'cancelled'
             when j.attempts >= j.max_attempts then 'platform'
             else j.error_class
           end,
           error_message = case
             when j.cancel_requested then coalesce(j.error_message, 'cancelled')
             when j.attempts >= j.max_attempts then 'lease expired after maximum attempts'
             else j.error_message
           end,
           lease_expires_at = null,
           lease_id = null,
           visible_at = case
             when not j.cancel_requested and j.attempts < j.max_attempts
               then now() + interval '5 seconds'
             else j.visible_at
           end
       from expired e
       where j.id = e.id
       returning j.*
     ),
     attempts_updated as (
       update attempts a
       set status = case when u.status = 'cancelled' then 'cancelled' else 'failed' end,
           finished_at = now(),
           error_class = case when u.status = 'cancelled' then 'cancelled' else 'platform' end,
           error_message = case when u.status = 'cancelled' then 'cancelled' else 'lease expired' end
       from updated u
       where a.job_id = u.id and a.status = 'running'
       returning a.id
     )
     select u.* from updated u
     order by u.id`,
  );
  const cancelledJobs = result.rows.filter((job) => job.status === "cancelled");
  const failedJobs = result.rows.filter((job) => job.status === "failed");
  const requeuedJobs = result.rows.filter((job) => job.status === "pending");
  if (requeuedJobs.length > 0) await notify(db, NOTIFY_CHANNELS.jobs);
  if (result.rows.length > 0) await notify(db, NOTIFY_CHANNELS.jobUpdates);
  return {
    failed: failedJobs.length,
    requeued: requeuedJobs.length,
    cancelled: cancelledJobs.length,
    failedJobs,
    requeuedJobs,
    cancelledJobs,
  };
}

export function errorCode(error: unknown): string | undefined {
  if (error === null || typeof error !== "object" || !("code" in error)) return undefined;
  return typeof error.code === "string" ? error.code : undefined;
}

export function backoffSeconds(attempt: number): number {
  const base = Math.min(30 * 2 ** Math.max(0, attempt - 1), 1800);
  return base + Math.floor(Math.random() * 5);
}
