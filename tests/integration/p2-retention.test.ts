import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { randomUUID } from "node:crypto";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import {
  appendLogs,
  deleteAuditBefore,
  deleteLogsBefore,
  deleteQualityResultsBefore,
  deleteTerminalJobsBefore,
  listLogs,
} from "../../src/db/repo.ts";

let env: TestEnv;
let connectionId: string;
let runningJobId: string;
let recentJobId: string;
let oldSucceededJobId: string;
let oldFailedJobId: string;
let oldCancelledJobId: string;
let oldPendingJobId: string;
let qualityCheckId: string;

const INDEX_NAMES = [
  "job_logs_ts",
  "quality_results_checked_at",
  "audit_log_ts",
  "jobs_terminal_finished_at",
  "event_deliveries_terminal_created_at",
];

async function count(sql: string, values: unknown[] = []): Promise<number> {
  const result = await env.db.query<{ n: string }>(sql, values);
  return Number(result.rows[0]?.n ?? 0);
}

describe("runtime retention and logging", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    connectionId = randomUUID();
    await env.db.query(
      `insert into connections (id, workspace_id, source_id, destination_id, name)
       values ($1, $2, $3, $4, $5)`,
      [connectionId, env.workspace.id, endpoints.source.id, endpoints.destination.id, "retention"],
    );

    runningJobId = randomUUID();
    recentJobId = randomUUID();
    oldSucceededJobId = randomUUID();
    oldFailedJobId = randomUUID();
    oldCancelledJobId = randomUUID();
    oldPendingJobId = randomUUID();

    await env.db.query(
      `insert into jobs (id, workspace_id, connection_id, status, created_at, finished_at)
       values
         ($1, $7, $8, 'running', now() - interval '10 days', null),
         ($2, $7, $8, 'succeeded', now() - interval '2 hours', now() - interval '1 hour'),
         ($3, $7, $8, 'succeeded', now() - interval '10 days', now() - interval '9 days'),
         ($4, $7, $8, 'failed', now() - interval '10 days', null),
         ($5, $7, $8, 'cancelled', now() - interval '10 days', now() - interval '8 days'),
         ($6, $7, $8, 'pending', now() - interval '10 days', null)`,
      [
        runningJobId,
        recentJobId,
        oldSucceededJobId,
        oldFailedJobId,
        oldCancelledJobId,
        oldPendingJobId,
        env.workspace.id,
        connectionId,
      ],
    );

    await env.db.query(
      `insert into attempts (id, job_id, n, status)
       values ($1, $2, 1, 'succeeded'), ($3, $4, 1, 'succeeded'), ($5, $6, 1, 'running')`,
      [
        randomUUID(),
        oldSucceededJobId,
        randomUUID(),
        recentJobId,
        randomUUID(),
        runningJobId,
      ],
    );
    await env.db.query(
      `insert into job_logs (job_id, attempt, ts, level, message)
       values
         ($1, 1, now() - interval '10 days', 'INFO', 'old cascaded'),
         ($2, 1, now() - interval '10 days', 'INFO', 'old kept job log'),
         ($2, 1, now(), 'INFO', 'recent log'),
         ($3, 1, now() - interval '10 days', 'INFO', 'old running log')`,
      [oldSucceededJobId, recentJobId, runningJobId],
    );

    qualityCheckId = randomUUID();
    await env.db.query(
      `insert into quality_checks (id, workspace_id, connection_id, namespace, stream, name, kind)
       values ($1, $2, $3, 'src', 'items', 'retention-check', 'row_count')`,
      [qualityCheckId, env.workspace.id, connectionId],
    );
    await env.db.query(
      `insert into quality_results (workspace_id, check_id, status, checked_at)
       values ($1, $2, 'passed', now() - interval '10 days'),
              ($1, $2, 'passed', now())`,
      [env.workspace.id, qualityCheckId],
    );

    await env.db.query(
      `insert into audit_log (workspace_id, action, ts)
       values ($1, 'retention.old', now() - interval '10 days'),
              ($1, 'retention.recent', now())`,
      [env.workspace.id],
    );
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("creates the runtime retention indexes", async () => {
    const rows = await env.db.query<{ indexname: string; indexdef: string }>(
      `select indexname, indexdef from pg_indexes
       where schemaname = 'public' and indexname = any($1::text[])
       order by indexname`,
      [INDEX_NAMES],
    );
    expect(rows.rows.map((row) => row.indexname)).toEqual([...INDEX_NAMES].sort());
    const byName = new Map(rows.rows.map((row) => [row.indexname, row.indexdef]));
    expect(byName.get("jobs_terminal_finished_at")).toMatch(/WHERE .*status/i);
    expect(byName.get("event_deliveries_terminal_created_at")).toMatch(/WHERE .*status/i);
  });

  it("inserts log entries in order and treats empty batches as no-ops", async () => {
    const jobId = randomUUID();
    await env.db.query(
      `insert into jobs (id, workspace_id, connection_id, status)
       values ($1, $2, $3, 'succeeded')`,
      [jobId, env.workspace.id, connectionId],
    );
    await appendLogs(env.db, jobId, 1, [
      { level: "INFO", message: "first" },
      { level: "WARN", message: "second" },
      { level: "ERROR", message: "third" },
    ]);
    await appendLogs(env.db, jobId, 1, []);
    const logs = await listLogs(env.db, jobId);
    expect(logs.map((log) => [log.level, log.message])).toEqual([
      ["INFO", "first"],
      ["WARN", "second"],
      ["ERROR", "third"],
    ]);
  });

  it("treats non-positive durations as no-ops", async () => {
    const beforeJobs = await count("select count(*)::text as n from jobs");
    const beforeLogs = await count("select count(*)::text as n from job_logs");
    const beforeResults = await count("select count(*)::text as n from quality_results");
    const beforeAudit = await count("select count(*)::text as n from audit_log");
    expect(await deleteLogsBefore(env.db, 0)).toBe(0);
    expect(await deleteLogsBefore(env.db, -5)).toBe(0);
    expect(await deleteTerminalJobsBefore(env.db, 0)).toBe(0);
    expect(await deleteTerminalJobsBefore(env.db, -5)).toBe(0);
    expect(await deleteQualityResultsBefore(env.db, 0)).toBe(0);
    expect(await deleteAuditBefore(env.db, 0)).toBe(0);
    expect(await count("select count(*)::text as n from jobs")).toBe(beforeJobs);
    expect(await count("select count(*)::text as n from job_logs")).toBe(beforeLogs);
    expect(await count("select count(*)::text as n from quality_results")).toBe(beforeResults);
    expect(await count("select count(*)::text as n from audit_log")).toBe(beforeAudit);
  });

  it("deletes old terminal jobs and cascades attempts and logs", async () => {
    const deleted = await deleteTerminalJobsBefore(env.db, 7);
    expect(deleted).toBe(3);

    const remainingJobs = await env.db.query<{ id: string }>("select id from jobs order by created_at");
    const remainingIds = remainingJobs.rows.map((row) => row.id);
    expect(remainingIds).toContain(runningJobId);
    expect(remainingIds).toContain(recentJobId);
    expect(remainingIds).toContain(oldPendingJobId);
    expect(remainingIds).not.toContain(oldSucceededJobId);
    expect(remainingIds).not.toContain(oldFailedJobId);
    expect(remainingIds).not.toContain(oldCancelledJobId);

    expect(
      await count("select count(*)::text as n from attempts where job_id = $1", [oldSucceededJobId]),
    ).toBe(0);
    expect(
      await count("select count(*)::text as n from job_logs where job_id = $1", [oldSucceededJobId]),
    ).toBe(0);
    expect(
      await count("select count(*)::text as n from attempts where job_id = $1", [recentJobId]),
    ).toBe(1);
    expect(
      await count("select count(*)::text as n from attempts where job_id = $1", [runningJobId]),
    ).toBe(1);
  });

  it("deletes old job logs", async () => {
    const deleted = await deleteLogsBefore(env.db, 7);
    expect(deleted).toBe(2);
    expect(
      await count("select count(*)::text as n from job_logs where job_id = $1 and message = $2", [
        recentJobId,
        "old kept job log",
      ]),
    ).toBe(0);
    expect(
      await count("select count(*)::text as n from job_logs where job_id = $1 and message = $2", [
        recentJobId,
        "recent log",
      ]),
    ).toBe(1);
  });

  it("deletes old quality results and audit entries", async () => {
    expect(await deleteQualityResultsBefore(env.db, 7)).toBe(1);
    const results = await env.db.query<{ status: string }>("select status from quality_results");
    expect(results.rows).toHaveLength(1);

    expect(await deleteAuditBefore(env.db, 7)).toBe(1);
    const actions = await env.db.query<{ action: string }>("select action from audit_log order by action");
    expect(actions.rows.map((row) => row.action)).toEqual(["retention.recent"]);
  });
});
