import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { Queryable } from "./event-repo.ts";
import type { TransformDiagnosticsView, TransformMode } from "../core/payload-transforms.ts";

export type PayloadTransformExecutionStatus = "succeeded" | "failed" | "cancelled";

export interface PayloadTransformExecutionRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  connection_name?: string;
  job_id: string | null;
  transform_id: string | null;
  transform_name: string;
  namespace: string;
  stream: string;
  mode: TransformMode;
  status: PayloadTransformExecutionStatus;
  job_attempt: number;
  input_rows: number;
  matched_rows: number;
  transformed_rows: number;
  skipped_rows: number;
  requests: number;
  attempts: number;
  retries: number;
  rate_limit_hits: number;
  status_code: number | null;
  duration_ms: number;
  error_message: string | null;
  diagnostics: TransformDiagnosticsView | null;
  created_at: Date;
}

export interface RecordPayloadTransformExecutionInput {
  workspaceId: string;
  connectionId: string;
  jobId: string | null;
  transformId: string | null;
  transformName: string;
  namespace: string;
  stream: string;
  mode: TransformMode;
  status: PayloadTransformExecutionStatus;
  jobAttempt: number;
  inputRows: number;
  matchedRows: number;
  transformedRows: number;
  skippedRows: number;
  requests: number;
  attempts: number;
  retries: number;
  rateLimitHits: number;
  statusCode: number | null;
  durationMs: number;
  errorMessage: string | null;
  diagnostics: TransformDiagnosticsView | null;
}

export async function recordPayloadTransformExecution(
  db: Db,
  input: RecordPayloadTransformExecutionInput,
): Promise<void> {
  await db.query(
    `insert into payload_transform_executions (
       id, workspace_id, connection_id, job_id, transform_id, transform_name, namespace, stream,
       mode, status, job_attempt, input_rows, matched_rows, transformed_rows, skipped_rows,
       requests, attempts, retries, rate_limit_hits, status_code, duration_ms, error_message,
       diagnostics
     ) values (
       $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19,
       $20, $21, $22, $23
     )`,
    [
      randomUUID(),
      input.workspaceId,
      input.connectionId,
      input.jobId,
      input.transformId,
      input.transformName,
      input.namespace,
      input.stream,
      input.mode,
      input.status,
      input.jobAttempt,
      input.inputRows,
      input.matchedRows,
      input.transformedRows,
      input.skippedRows,
      input.requests,
      input.attempts,
      input.retries,
      input.rateLimitHits,
      input.statusCode,
      input.durationMs,
      input.errorMessage,
      input.diagnostics ? JSON.stringify(input.diagnostics) : null,
    ],
  );
}

export interface ListPayloadTransformExecutionsFilters {
  transformId?: string;
  connectionId?: string;
  jobId?: string;
  status?: PayloadTransformExecutionStatus;
  limit?: number;
  offset?: number;
}

export async function listPayloadTransformExecutions(
  db: Db,
  workspaceId: string,
  filters: ListPayloadTransformExecutionsFilters = {},
): Promise<PayloadTransformExecutionRow[]> {
  const values: unknown[] = [workspaceId];
  let sql = `select e.*, c.name as connection_name
               from payload_transform_executions e
               join connections c on c.id = e.connection_id
              where e.workspace_id = $1`;
  const add = (column: string, value: unknown): void => {
    values.push(value);
    sql += ` and ${column} = $${values.length}`;
  };
  if (filters.transformId) add("e.transform_id", filters.transformId);
  if (filters.connectionId) add("e.connection_id", filters.connectionId);
  if (filters.jobId) add("e.job_id", filters.jobId);
  if (filters.status) add("e.status", filters.status);
  const limit = Math.min(Math.max(filters.limit ?? 100, 1), 200);
  values.push(limit);
  sql += ` order by e.created_at desc, e.id desc limit $${values.length}`;
  const offset = Math.max(filters.offset ?? 0, 0);
  if (offset > 0) {
    values.push(offset);
    sql += ` offset $${values.length}`;
  }
  return (await db.query<PayloadTransformExecutionRow>(sql, values)).rows;
}

export async function deletePayloadTransformExecutionsBefore(
  db: Queryable,
  days: number,
): Promise<number> {
  if (!(days > 0)) return 0;
  const result = await db.query(
    "delete from payload_transform_executions where created_at < now() - ($1 || ' days')::interval",
    [String(Math.max(1, days))],
  );
  return result.rowCount ?? 0;
}
