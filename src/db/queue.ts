import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { AttemptRow, JobRow, JobStream } from "./repo.ts";
import { emitEventSafe, type Queryable } from "./event-repo.ts";

export const LEASE_SECONDS = 90;
export const MAX_ATTEMPTS = 10;

export interface JobWithConnection extends JobRow {
  connection_name: string;
  /** Records committed by the latest attempt. */
  progress_done: number | null;
  /** Records the latest attempt expects to read; null when unknown. */
  progress_total: number | null;
  attempt_number: number | null;
  attempt_status: AttemptRow["status"] | null;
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

export async function enqueueJob(
  db: Db,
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

  return db.transaction(async (client) => {
    // Serialize enqueue decisions so the queue-depth check cannot be raced.
    await client.query("select pg_advisory_xact_lock(hashtext('gasbyte.queue'))");
    const existing = await client.query<JobRow>(
      `select * from jobs
       where connection_id = $1 and status in ('pending', 'claimed', 'running')
       order by created_at desc limit 1`,
      [connectionId],
    );
    if (existing.rows[0]) return { job: existing.rows[0], existing: true };

    const pending = await client.query<{ n: number }>(
      "select count(*)::int as n from jobs where status = 'pending'",
    );
    if (pending.rows[0]!.n >= maxQueueDepth) {
      throw new Error(`queue is full: ${pending.rows[0]!.n} pending jobs (limit ${maxQueueDepth})`);
    }

    const job = await client.query<JobRow>(
      `insert into jobs (id, workspace_id, connection_id, trigger, status, max_attempts, priority, streams)
       values ($1, $2, $3, $4, 'pending', $5, $6, $7::jsonb) returning *`,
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
    return { job: created, existing: false };
  });
}

export async function claimJob(db: Db): Promise<JobRow | null> {
  try {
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
           lease_expires_at = now() + interval '${LEASE_SECONDS} seconds',
           started_at = coalesce(started_at, now())
       where id = (select id from candidate)
       returning *`,
    );
    return result.rows[0] ?? null;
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
): Promise<MarkRunningResult> {
  const result = await db.query<JobRow & { was_start_notified: boolean }>(
    `with target as (
       select id, start_notified from jobs
       where id = $1 and status = 'claimed'
         and ($2::int is null or attempts = $2)
       for update
     )
     update jobs
     set status = 'running', start_notified = true
     from target
     where jobs.id = target.id
     returning jobs.*, target.start_notified as was_start_notified`,
    [jobId, expectedAttempt ?? null],
  );
  const row = result.rows[0];
  return { ok: row !== undefined, firstStart: row !== undefined && !row.was_start_notified };
}

export async function markRunning(
  db: Queryable,
  jobId: string,
  expectedAttempt?: number,
): Promise<boolean> {
  return (await markRunningWithStart(db, jobId, expectedAttempt)).ok;
}

export async function heartbeat(db: Db, jobId: string, expectedAttempt?: number): Promise<boolean> {
  const result = await db.query(
    `update jobs set lease_expires_at = now() + interval '${LEASE_SECONDS} seconds'
     where id = $1
       and status in ('claimed', 'running')
       and ($2::int is null or attempts = $2)`,
    [jobId, expectedAttempt ?? null],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function isCancelRequested(db: Db, jobId: string): Promise<boolean> {
  const row = await db.query<{ cancel_requested: boolean }>("select cancel_requested from jobs where id = $1", [jobId]);
  return row.rows[0]?.cancel_requested ?? false;
}

export async function requestCancel(db: Db, workspaceId: string, jobId: string): Promise<boolean> {
  const result = await db.query(
    `update jobs set cancel_requested = true
     where id = $1 and workspace_id = $2 and status in ('pending', 'claimed', 'running')`,
    [jobId, workspaceId],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function finishJob(
  db: Queryable,
  jobId: string,
  status: "succeeded" | "failed" | "cancelled",
  error?: { class: string; message: string },
  expectedAttempt?: number,
): Promise<boolean> {
  const result = await db.query(
    `update jobs
     set status = $2, finished_at = now(), lease_expires_at = null,
         error_class = $3, error_message = $4
     where id = $1
       and ($5::int is null or (attempts = $5 and status in ('claimed', 'running')))`,
    [jobId, status, error?.class ?? null, error?.message ?? null, expectedAttempt ?? null],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function scheduleRetry(
  db: Queryable,
  jobId: string,
  error: { class: string; message: string },
  delaySeconds: number,
  expectedAttempt?: number,
): Promise<boolean> {
  const result = await db.query(
    `update jobs
     set status = 'pending', visible_at = now() + ($2 || ' seconds')::interval,
         lease_expires_at = null, error_class = $3, error_message = $4
     where id = $1
       and ($5::int is null or (attempts = $5 and status in ('claimed', 'running')))`,
    [jobId, String(Math.max(1, Math.round(delaySeconds))), error.class, error.message, expectedAttempt ?? null],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function getJob(db: Db, workspaceId: string, jobId: string): Promise<JobWithConnection | null> {
  const row = await db.query<JobWithConnection>(
    `select j.*, c.name as connection_name,
       a.records::double precision as progress_done,
       a.planned_records::double precision as progress_total,
       a.n as attempt_number,
       a.status as attempt_status
     from jobs j
     join connections c on c.id = j.connection_id
     left join lateral (
       select n, status, records, planned_records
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
         a.records::double precision as progress_done,
         a.planned_records::double precision as progress_total,
         a.n as attempt_number,
         a.status as attempt_status
       from jobs j
       join connections c on c.id = j.connection_id
       left join lateral (
         select n, status, records, planned_records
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
): Promise<void> {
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
}

/** Persist live counters without changing the attempt's terminal status. */
export async function updateAttemptProgress(
  db: Queryable,
  attemptId: string,
  progress: { records: number; plannedRecords: number | null },
): Promise<void> {
  await db.query(
    `update attempts set records = $2, planned_records = $3
     where id = $1 and status = 'running'`,
    [attemptId, progress.records, progress.plannedRecords],
  );
}

export interface ReapedLeases {
  failed: number;
  requeued: number;
  failedJobs: JobRow[];
  requeuedJobs: JobRow[];
}

export async function reapExpiredLeases(db: Queryable): Promise<ReapedLeases> {
  const failed = await db.query<JobRow>(
    `update jobs set status = 'failed', error_class = 'platform',
       error_message = 'lease expired after maximum attempts', finished_at = now(), lease_expires_at = null
     where status in ('claimed', 'running') and lease_expires_at < now() and attempts >= max_attempts
     returning *`,
  );
  const requeued = await db.query<JobRow>(
    `update jobs set status = 'pending', lease_expires_at = null,
       visible_at = now() + interval '5 seconds'
     where status in ('claimed', 'running') and lease_expires_at < now() and attempts < max_attempts
     returning *`,
  );
  return {
    failed: failed.rows.length,
    requeued: requeued.rows.length,
    failedJobs: failed.rows,
    requeuedJobs: requeued.rows,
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
