import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { Queryable } from "./event-repo.ts";
import type { JsonObject } from "../core/types.ts";

export type QualityKind = "row_count" | "freshness" | "null_fraction" | "duplicate_count";
export type QualityStatus = "passed" | "failed" | "error";

export interface QualityCheckRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  namespace: string;
  stream: string;
  name: string;
  kind: QualityKind;
  column_name: string | null;
  config: JsonObject;
  enabled: boolean;
  created_at: Date;
  updated_at: Date;
}

export interface QualityResultRow {
  id: number;
  workspace_id: string;
  check_id: string;
  job_id: string | null;
  status: QualityStatus;
  observed: number | null;
  message: string | null;
  sample: unknown;
  last_good_at: Date | null;
  checked_at: Date;
}

export interface QualityCheckWithResult extends QualityCheckRow {
  last_status: QualityStatus | null;
  last_observed: number | null;
  last_message: string | null;
  last_sample: unknown;
  last_checked_at: Date | null;
  last_good_at: Date | null;
}

export interface NewQualityCheck {
  namespace: string;
  stream: string;
  name: string;
  kind: QualityKind;
  columnName: string | null;
  config: JsonObject;
  enabled?: boolean;
}

export async function createQualityCheck(
  db: Db,
  workspaceId: string,
  connectionId: string,
  input: NewQualityCheck,
): Promise<QualityCheckRow> {
  const row = await db.query<QualityCheckRow>(
    `insert into quality_checks
       (id, workspace_id, connection_id, namespace, stream, name, kind, column_name, config, enabled)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
     returning *`,
    [
      randomUUID(),
      workspaceId,
      connectionId,
      input.namespace,
      input.stream,
      input.name,
      input.kind,
      input.columnName,
      input.config,
      input.enabled ?? true,
    ],
  );
  return row.rows[0]!;
}

export async function listQualityChecks(
  db: Db,
  workspaceId: string,
  connectionId: string,
): Promise<QualityCheckWithResult[]> {
  const rows = await db.query<QualityCheckWithResult>(
    `select q.*, r.status as last_status, r.observed as last_observed,
            r.message as last_message, r.sample as last_sample,
            r.checked_at as last_checked_at, r.last_good_at
     from quality_checks q
     left join lateral (
       select status, observed, message, sample, checked_at, last_good_at
       from quality_results
       where check_id = q.id
       order by checked_at desc, id desc
       limit 1
     ) r on true
     where q.workspace_id = $1 and q.connection_id = $2
     order by q.stream, q.name`,
    [workspaceId, connectionId],
  );
  return rows.rows;
}

export async function getQualityCheck(db: Db, workspaceId: string, id: string): Promise<QualityCheckRow | null> {
  const row = await db.query<QualityCheckRow>(
    "select * from quality_checks where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return row.rows[0] ?? null;
}

export async function listEnabledQualityChecks(db: Db, connectionId: string): Promise<QualityCheckRow[]> {
  return (
    await db.query<QualityCheckRow>(
      "select * from quality_checks where connection_id = $1 and enabled = true order by stream, name",
      [connectionId],
    )
  ).rows;
}

export async function updateQualityCheck(
  db: Db,
  workspaceId: string,
  id: string,
  patch: {
    name?: string;
    kind?: QualityKind;
    columnName?: string | null;
    config?: JsonObject;
    enabled?: boolean;
  },
): Promise<QualityCheckRow | null> {
  const sets: string[] = [];
  const values: unknown[] = [workspaceId, id];
  const add = (column: string, value: unknown): void => {
    values.push(value);
    sets.push(`${column} = $${values.length}`);
  };
  if (patch.name !== undefined) add("name", patch.name);
  if (patch.kind !== undefined) add("kind", patch.kind);
  if (patch.columnName !== undefined) add("column_name", patch.columnName);
  if (patch.config !== undefined) add("config", patch.config);
  if (patch.enabled !== undefined) add("enabled", patch.enabled);
  if (sets.length === 0) return getQualityCheck(db, workspaceId, id);
  add("updated_at", new Date());
  const row = await db.query<QualityCheckRow>(
    `update quality_checks set ${sets.join(", ")} where workspace_id = $1 and id = $2 returning *`,
    values,
  );
  return row.rows[0] ?? null;
}

export async function deleteQualityCheck(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from quality_checks where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export async function insertQualityResult(
  db: Queryable,
  input: {
    workspaceId: string;
    checkId: string;
    jobId: string | null;
    status: QualityStatus;
    observed: number | null;
    message: string | null;
    sample: unknown;
    lastGoodAt: Date | null;
  },
): Promise<QualityResultRow> {
  const row = await db.query<QualityResultRow>(
    `insert into quality_results
       (workspace_id, check_id, job_id, status, observed, message, sample, last_good_at)
     values ($1, $2, $3, $4, $5, $6, $7, $8)
     returning *`,
    [
      input.workspaceId,
      input.checkId,
      input.jobId,
      input.status,
      input.observed,
      input.message,
      input.sample === undefined ? null : JSON.stringify(input.sample),
      input.lastGoodAt,
    ],
  );
  return row.rows[0]!;
}

export async function lastPassedAt(db: Db, checkId: string): Promise<Date | null> {
  const row = await db.query<{ checked_at: Date }>(
    "select checked_at from quality_results where check_id = $1 and status = 'passed' order by checked_at desc limit 1",
    [checkId],
  );
  return row.rows[0]?.checked_at ?? null;
}

export async function listQualityResults(
  db: Db,
  workspaceId: string,
  options: { connectionId?: string; checkId?: string; limit?: number } = {},
): Promise<QualityResultRow[]> {
  return (
    await db.query<QualityResultRow>(
      `select r.* from quality_results r
       join quality_checks q on q.id = r.check_id
       where r.workspace_id = $1
         and ($2::uuid is null or q.connection_id = $2::uuid)
         and ($3::uuid is null or r.check_id = $3::uuid)
       order by r.checked_at desc, r.id desc
       limit $4`,
      [workspaceId, options.connectionId ?? null, options.checkId ?? null, Math.min(options.limit ?? 100, 500)],
    )
  ).rows;
}
