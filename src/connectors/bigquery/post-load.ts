import type { Job } from "@google-cloud/bigquery";
import type { JsonObject } from "../../core/types.ts";
import { CancelledError, isCancelled } from "../../core/errors.ts";
import {
  createBigQueryClient,
  destinationTableName,
  parseBigQueryConfig,
  quoteIdent,
  qualifiedBigQueryTableIn,
} from "./common.ts";

export interface BigQueryPostLoadQueryOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
}

export interface BigQueryPostLoadClient {
  query(sql: string, options?: BigQueryPostLoadQueryOptions): Promise<Array<Record<string, unknown>>>;
  close(): Promise<void>;
}

/** Run post-load SQL against the destination dataset with cancellation and job timeouts. */
export function openBigQueryPostLoadClient(config: JsonObject): BigQueryPostLoadClient {
  const parsed = parseBigQueryConfig(config);
  const client = createBigQueryClient(parsed);
  const defaultDataset = { projectId: parsed.project_id, datasetId: parsed.dataset };

  return {
    async query(sql, options = {}) {
      const { signal, timeoutMs } = options;
      if (signal?.aborted) throw new CancelledError();
      let job: Job | null = null;
      let aborted = false;
      const onAbort = (): void => {
        aborted = true;
        if (job) void job.cancel().catch(() => undefined);
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        const [created] = await client.createQueryJob({
          query: sql,
          ...(parsed.location ? { location: parsed.location } : {}),
          defaultDataset,
          ...(timeoutMs && timeoutMs > 0 ? { jobTimeoutMs: timeoutMs } : {}),
        });
        job = created;
        if (signal?.aborted || aborted) {
          await job.cancel().catch(() => undefined);
          throw new CancelledError();
        }
        const [rows] = await job.getQueryResults();
        if (signal?.aborted || aborted) throw new CancelledError();
        return rows as Array<Record<string, unknown>>;
      } catch (error) {
        if (signal?.aborted || aborted || isCancelled(error)) throw new CancelledError();
        throw error;
      } finally {
        signal?.removeEventListener("abort", onAbort);
      }
    },
    async close() {
      // The BigQuery client is stateless per call; there is no connection to close.
    },
  };
}

/** Fully qualified typed destination table for a stream. */
export function bigQueryPostLoadTable(
  config: JsonObject,
  stream: { namespace?: string; stream: string },
): string {
  const parsed = parseBigQueryConfig(config);
  const table = destinationTableName(config, stream);
  return qualifiedBigQueryTableIn(parsed, table.schema, table.table);
}

function activeClause(alias?: string): string {
  const column = `${alias ? `${alias}.` : ""}${quoteIdent("_deleted")}`;
  return `NOT COALESCE(${column}, FALSE)`;
}

export function bigQueryRowCountSql(table: string): string {
  return `SELECT COUNT(*) AS value FROM ${table} WHERE ${activeClause()}`;
}

export function bigQueryFreshnessSql(table: string, column: string): string {
  return `SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), TIMESTAMP(MAX(${quoteIdent(column)})), MILLISECOND) / 1000.0 AS value
FROM ${table} WHERE ${activeClause()}`;
}

export function bigQueryNullFractionSql(table: string, column: string): string {
  return `SELECT AVG(CASE WHEN ${quoteIdent(column)} IS NULL THEN 1.0 ELSE 0 END) AS value
FROM ${table} WHERE ${activeClause()}`;
}

export function bigQueryNullSampleSql(table: string, column: string): string {
  return `SELECT TO_JSON_STRING(t) AS row FROM ${table} AS t
WHERE ${activeClause("t")} AND t.${quoteIdent(column)} IS NULL LIMIT 5`;
}

export function bigQueryDuplicateCountSql(table: string, columns: string[], allowed: number): string {
  const key = columns.map(quoteIdent).join(", ");
  return `SELECT COALESCE(SUM(n - 1), 0) AS value FROM (
  SELECT COUNT(*) AS n FROM ${table} WHERE ${activeClause()}
  GROUP BY ${key} HAVING COUNT(*) > ${allowed + 1}
) AS duplicates`;
}

export function bigQueryDuplicateSampleSql(table: string, columns: string[], allowed: number): string {
  const key = columns.map(quoteIdent).join(", ");
  return `SELECT TO_JSON_STRING(STRUCT(
  JSON_ARRAY(${columns.map(quoteIdent).join(", ")}) AS columns,
  COUNT(*) AS \`count\`
)) AS row
FROM ${table} WHERE ${activeClause()}
GROUP BY ${key}
HAVING COUNT(*) > ${allowed + 1}
ORDER BY COUNT(*) DESC LIMIT 5`;
}
