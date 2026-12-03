import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { AttemptRow, JobRow } from "./repo.ts";

export const LEASE_SECONDS = 90;
export const MAX_ATTEMPTS = 10;

export interface JobWithConnection extends JobRow {
  connection_name: string;
}

export interface EnqueueOptions {
  priority?: number;
  maxQueueDepth?: number;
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
      `insert into jobs (id, workspace_id, connection_id, trigger, status, max_attempts, priority)
       values ($1, $2, $3, $4, 'pending', $5, $6) returning *`,
      [randomUUID(), workspaceId, connectionId, trigger, MAX_ATTEMPTS, priority],
    );
    return { job: job.rows[0]!, existing: false };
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

export async function markRunning(db: Db, jobId: string, expectedAttempt?: number): Promise<boolean> {
  const result = await db.query(
    `update jobs set status = 'running'
     where id = $1 and status = 'claimed'
       and ($2::int is null or attempts = $2)`,
    [jobId, expectedAttempt ?? null],
  );
  return (result.rowCount ?? 0) > 0;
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
  db: Db,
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
  db: Db,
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
    `select j.*, c.name as connection_name from jobs j
     join connections c on c.id = j.connection_id
     where j.workspace_id = $1 and j.id = $2`,
    [workspaceId, jobId],
  );
  return row.rows[0] ?? null;
}

export async function listJobs(
  db: Db,
  workspaceId: string,
  options: { connectionId?: string; limit?: number } = {},
): Promise<JobWithConnection[]> {
  return (
    await db.query<JobWithConnection>(
      `select j.*, c.name as connection_name from jobs j
       join connections c on c.id = j.connection_id
       where j.workspace_id = $1 and ($2::uuid is null or j.connection_id = $2::uuid)
       order by j.created_at desc
       limit $3`,
      [workspaceId, options.connectionId ?? null, Math.min(options.limit ?? 50, 200)],
    )
  ).rows;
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
  db: Db,
  attemptId: string,
  status: "succeeded" | "failed" | "cancelled",
  stats: { records: number; bytes: number },
  error?: { class: string; message: string },
): Promise<void> {
  await db.query(
    `update attempts
     set status = $2, finished_at = now(), records = $3, bytes = $4, error_class = $5, error_message = $6
     where id = $1`,
    [attemptId, status, stats.records, stats.bytes, error?.class ?? null, error?.message ?? null],
  );
}

export async function reapExpiredLeases(db: Db): Promise<{ failed: number; requeued: number }> {
  const failed = await db.query(
    `update jobs set status = 'failed', error_class = 'platform',
       error_message = 'lease expired after maximum attempts', finished_at = now(), lease_expires_at = null
     where status in ('claimed', 'running') and lease_expires_at < now() and attempts >= max_attempts`,
  );
  const requeued = await db.query(
    `update jobs set status = 'pending', lease_expires_at = null,
       visible_at = now() + interval '5 seconds'
     where status in ('claimed', 'running') and lease_expires_at < now() and attempts < max_attempts`,
  );
  return { failed: failed.rowCount ?? 0, requeued: requeued.rowCount ?? 0 };
}

export function errorCode(error: unknown): string | undefined {
  if (error === null || typeof error !== "object" || !("code" in error)) return undefined;
  return typeof error.code === "string" ? error.code : undefined;
}

export function backoffSeconds(attempt: number): number {
  const base = Math.min(30 * 2 ** Math.max(0, attempt - 1), 1800);
  return base + Math.floor(Math.random() * 5);
}
