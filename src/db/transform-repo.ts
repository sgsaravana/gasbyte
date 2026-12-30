import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { Queryable } from "./event-repo.ts";
import type { Schedule } from "../core/schedule.ts";
import type { TransformRunTrigger } from "./repo.ts";

export interface TransformModelRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  name: string;
  sql: string;
  depends_on: string[];
  enabled: boolean;
  schedule: Schedule;
  run_after_sync: boolean;
  next_run_at: Date | null;
  created_at: Date;
  updated_at: Date;
}

export interface TransformResult {
  name: string;
  status: "succeeded" | "failed" | "skipped";
  duration_ms: number;
  error?: string;
}

export interface TransformRunRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  job_id: string | null;
  trigger: TransformRunTrigger;
  status: "succeeded" | "partial" | "failed";
  results: TransformResult[];
  error_message: string | null;
  started_at: Date;
  finished_at: Date | null;
  duration_ms: number;
}

export async function createTransformModel(
  db: Db,
  workspaceId: string,
  connectionId: string,
  input: {
    name: string;
    sql: string;
    dependsOn?: string[];
    enabled?: boolean;
    schedule?: Schedule;
    runAfterSync?: boolean;
    nextRunAt?: Date | null;
  },
): Promise<TransformModelRow> {
  const row = await db.query<TransformModelRow>(
    `insert into transform_models
       (id, workspace_id, connection_id, name, sql, depends_on, enabled, schedule, run_after_sync, next_run_at)
     values ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10)
     returning *`,
    [
      randomUUID(),
      workspaceId,
      connectionId,
      input.name,
      input.sql,
      input.dependsOn ?? [],
      input.enabled ?? true,
      JSON.stringify(input.schedule ?? { type: "manual" }),
      input.runAfterSync ?? true,
      input.nextRunAt ?? null,
    ],
  );
  return row.rows[0]!;
}

export async function listTransformModels(db: Db, workspaceId: string, connectionId: string): Promise<TransformModelRow[]> {
  return (
    await db.query<TransformModelRow>(
      "select * from transform_models where workspace_id = $1 and connection_id = $2 order by name",
      [workspaceId, connectionId],
    )
  ).rows;
}

export async function listEnabledTransformModels(db: Db, connectionId: string): Promise<TransformModelRow[]> {
  return (
    await db.query<TransformModelRow>(
      "select * from transform_models where connection_id = $1 and enabled = true order by name",
      [connectionId],
    )
  ).rows;
}

export async function getTransformModel(db: Db, workspaceId: string, id: string): Promise<TransformModelRow | null> {
  const row = await db.query<TransformModelRow>(
    "select * from transform_models where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return row.rows[0] ?? null;
}

export async function updateTransformModel(
  db: Db,
  workspaceId: string,
  id: string,
  patch: {
    name?: string;
    sql?: string;
    dependsOn?: string[];
    enabled?: boolean;
    schedule?: Schedule;
    runAfterSync?: boolean;
    nextRunAt?: Date | null;
  },
): Promise<TransformModelRow | null> {
  const sets: string[] = [];
  const values: unknown[] = [workspaceId, id];
  const add = (column: string, value: unknown): void => {
    values.push(value);
    sets.push(`${column} = $${values.length}`);
  };
  if (patch.name !== undefined) add("name", patch.name);
  if (patch.sql !== undefined) add("sql", patch.sql);
  if (patch.dependsOn !== undefined) add("depends_on", patch.dependsOn);
  if (patch.enabled !== undefined) add("enabled", patch.enabled);
  if (patch.schedule !== undefined) add("schedule", JSON.stringify(patch.schedule));
  if (patch.runAfterSync !== undefined) add("run_after_sync", patch.runAfterSync);
  if (patch.nextRunAt !== undefined) add("next_run_at", patch.nextRunAt);
  if (sets.length === 0) return getTransformModel(db, workspaceId, id);
  add("updated_at", new Date());
  const row = await db.query<TransformModelRow>(
    `update transform_models set ${sets.join(", ")} where workspace_id = $1 and id = $2 returning *`,
    values,
  );
  return row.rows[0] ?? null;
}

export async function deleteTransformModel(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from transform_models where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export async function listDueScheduledTransformModels(
  db: Db,
  now: Date,
  limit = 100,
): Promise<TransformModelRow[]> {
  return (
    await db.query<TransformModelRow>(
      `select tm.*
       from transform_models tm
       join connections c on c.id = tm.connection_id
       where tm.enabled = true
         and c.status = 'active'
         and tm.schedule->>'type' <> 'manual'
         and (tm.next_run_at is null or tm.next_run_at <= $1)
       order by tm.next_run_at nulls first, tm.id
       limit $2`,
      [now, Math.min(Math.max(limit, 1), 500)],
    )
  ).rows;
}

export async function setTransformNextRunAt(
  db: Db,
  modelId: string,
  nextRunAt: Date | null,
): Promise<void> {
  await db.query("update transform_models set next_run_at = $2, updated_at = now() where id = $1", [
    modelId,
    nextRunAt,
  ]);
}

export async function createTransformRun(
  db: Queryable,
  input: {
    workspaceId: string;
    connectionId: string;
    jobId: string | null;
    trigger: TransformRunTrigger;
    status: TransformRunRow["status"];
    results: TransformResult[];
    errorMessage: string | null;
    startedAt: Date;
    durationMs: number;
  },
): Promise<TransformRunRow> {
  const row = await db.query<TransformRunRow>(
    `insert into transform_runs
       (id, workspace_id, connection_id, job_id, trigger, status, results, error_message, started_at, finished_at, duration_ms)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, now(), $10)
     returning *`,
    [
      randomUUID(),
      input.workspaceId,
      input.connectionId,
      input.jobId,
      input.trigger,
      input.status,
      JSON.stringify(input.results),
      input.errorMessage,
      input.startedAt,
      input.durationMs,
    ],
  );
  return row.rows[0]!;
}

export async function listTransformRuns(
  db: Db,
  workspaceId: string,
  connectionId: string,
  limit = 20,
): Promise<TransformRunRow[]> {
  return (
    await db.query<TransformRunRow>(
      `select * from transform_runs
       where workspace_id = $1 and connection_id = $2
       order by started_at desc
       limit $3`,
      [workspaceId, connectionId, Math.min(limit, 100)],
    )
  ).rows;
}
