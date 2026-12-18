import type { Db } from "../db/client.ts";
import type { QualityCheckRow, QualityResultRow } from "../db/quality-repo.ts";
import { insertQualityResult, lastPassedAt, listEnabledQualityChecks } from "../db/quality-repo.ts";
import type { JsonObject } from "../core/types.ts";
import { CancelledError, ConnectorError, isCancelled, publicError } from "../core/errors.ts";
import {
  bindPgAbort,
  connectPg,
  connectorStatementTimeoutMs,
  qualified,
  quoteIdent,
} from "../connectors/postgres/common.ts";
import { destinationTableName } from "../connectors/destination-postgres.ts";
import { bigQueryValue } from "../connectors/bigquery/common.ts";
import {
  bigQueryDuplicateCountSql,
  bigQueryDuplicateSampleSql,
  bigQueryFreshnessSql,
  bigQueryNullFractionSql,
  bigQueryNullSampleSql,
  bigQueryPostLoadTable,
  bigQueryRowCountSql,
  openBigQueryPostLoadClient,
  type BigQueryPostLoadClient,
} from "../connectors/bigquery/post-load.ts";
import { emitEventSafe } from "../db/event-repo.ts";

export interface QualityRunSummary {
  checks: number;
  passed: number;
  failed: number;
  errors: number;
  results: QualityResultRow[];
}

export interface QualityRunInput {
  workspaceId: string;
  connectionId: string;
  jobId: string | null;
  destinationConnector: string;
  destinationConfig: JsonObject;
  streams: Array<{ namespace: string; stream: string; columnRenames?: Record<string, string> }>;
  signal?: AbortSignal;
}

export interface QualityDeps {
  db: Db;
  log?: (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string) => void;
}

function numberConfig(config: JsonObject, key: string): number | null {
  const value = config[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function columnsConfig(check: QualityCheckRow, renames: Record<string, string>): string[] {
  const value = check.config.columns;
  if (Array.isArray(value)) {
    return value
      .filter((column): column is string => typeof column === "string" && column.length > 0)
      .map((column) => renames[column] ?? column);
  }
  return check.column_name ? [renames[check.column_name] ?? check.column_name] : [];
}

function activeClause(): string {
  return `not ${quoteIdent("_deleted")}`;
}

function checkMessage(check: QualityCheckRow, observed: number | null): string {
  switch (check.kind) {
    case "row_count": {
      const min = numberConfig(check.config, "min");
      const max = numberConfig(check.config, "max");
      return `row_count ${observed ?? 0} outside configured range (${min ?? "-∞"}, ${max ?? "∞"})`;
    }
    case "freshness":
      return `freshness ${observed === null ? "no rows" : `${observed.toFixed(1)}s`} exceeds ${numberConfig(check.config, "max_age_seconds")}s`;
    case "null_fraction":
      return `null_fraction ${observed === null ? "no rows" : (observed * 100).toFixed(2)}% exceeds ${(
        (numberConfig(check.config, "max_fraction") ?? 0) * 100
      ).toFixed(2)}%`;
    case "duplicate_count":
      return `duplicate_count ${observed ?? 0} exceeds ${numberConfig(check.config, "max_duplicates") ?? 0}`;
  }
}

function passes(check: QualityCheckRow, observed: number | null): boolean {
  if (observed === null) return false;
  switch (check.kind) {
    case "row_count": {
      const min = numberConfig(check.config, "min");
      const max = numberConfig(check.config, "max");
      if (min !== null && observed < min) return false;
      if (max !== null && observed > max) return false;
      return true;
    }
    case "freshness": {
      const maxAge = numberConfig(check.config, "max_age_seconds");
      return maxAge !== null && observed <= maxAge;
    }
    case "null_fraction": {
      const max = numberConfig(check.config, "max_fraction") ?? 0;
      return observed <= max;
    }
    case "duplicate_count": {
      const max = numberConfig(check.config, "max_duplicates") ?? 0;
      return observed <= max;
    }
  }
}

interface QualityEvaluation {
  status: "passed" | "failed";
  observed: number | null;
  message: string;
  sample: unknown;
}

interface QualityBackend {
  evaluate(
    check: QualityCheckRow,
    stream: { namespace: string; stream: string },
    renames: Record<string, string>,
  ): Promise<QualityEvaluation>;
  close(): Promise<void>;
}

async function evaluatePostgres(
  client: Awaited<ReturnType<typeof connectPg>>,
  check: QualityCheckRow,
  table: string,
  renames: Record<string, string>,
): Promise<QualityEvaluation> {
  const active = activeClause();
  if (check.kind === "row_count") {
    const result = await client.query<{ value: number }>(`select count(*)::float8 as value from ${table} where ${active}`);
    const observed = Number(result.rows[0]?.value ?? 0);
    return {
      status: passes(check, observed) ? "passed" : "failed",
      observed,
      message: passes(check, observed) ? `row_count ${observed}` : checkMessage(check, observed),
      sample: null,
    };
  }

  if (check.kind === "freshness") {
    if (!check.column_name) throw new Error("freshness check requires a column");
    const column = renames[check.column_name] ?? check.column_name;
    const result = await client.query<{ value: number | null }>(
      `select extract(epoch from (now() - max(${quoteIdent(column)})))::float8 as value
       from ${table} where ${active}`,
    );
    const observed = result.rows[0]?.value === null || result.rows[0]?.value === undefined ? null : Number(result.rows[0].value);
    return {
      status: passes(check, observed) ? "passed" : "failed",
      observed,
      message: passes(check, observed) ? `freshness ${observed?.toFixed(1)}s` : checkMessage(check, observed),
      sample: null,
    };
  }

  if (check.kind === "null_fraction") {
    if (!check.column_name) throw new Error("null_fraction check requires a column");
    const column = renames[check.column_name] ?? check.column_name;
    const result = await client.query<{ value: number | null }>(
      `select avg(case when ${quoteIdent(column)} is null then 1.0 else 0 end)::float8 as value
       from ${table} where ${active}`,
    );
    const observed = result.rows[0]?.value === null || result.rows[0]?.value === undefined ? null : Number(result.rows[0].value);
    const passed = passes(check, observed);
    const sample = passed
      ? null
      : (
          await client.query(
            `select to_jsonb(t) as row from ${table} t
             where ${active} and ${quoteIdent(column)} is null limit 5`,
          )
        ).rows.map((row) => row.row);
    return {
      status: passed ? "passed" : "failed",
      observed,
      message: passed ? `null_fraction ${(observed! * 100).toFixed(2)}%` : checkMessage(check, observed),
      sample,
    };
  }

  const columns = columnsConfig(check, renames);
  if (columns.length === 0) throw new Error("duplicate_count check requires at least one column");
  const key = columns.map(quoteIdent).join(", ");
  const allowed = numberConfig(check.config, "max_duplicates") ?? 0;
  const result = await client.query<{ value: number }>(
    `select coalesce(sum(n - 1), 0)::float8 as value from (
       select count(*)::int as n from ${table} where ${active}
       group by ${key} having count(*) > $1 + 1
     ) duplicates`,
    [allowed],
  );
  const observed = Number(result.rows[0]?.value ?? 0);
  const passed = passes(check, observed);
  const sample = passed
    ? null
    : (
        await client.query(
          `select jsonb_build_object(
             'columns', jsonb_build_array(${columns.map((column) => quoteIdent(column)).join(", ")}),
             'count', count(*)
           ) as row
           from ${table} where ${active}
           group by ${key}
           having count(*) > $1 + 1
           order by count(*) desc limit 5`,
          [allowed],
        )
      ).rows.map((row) => row.row);
  return {
    status: passed ? "passed" : "failed",
    observed,
    message: passed ? `duplicate_count ${observed}` : checkMessage(check, observed),
    sample,
  };
}

function bigQueryNumber(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const normalized = bigQueryValue(value);
  if (normalized === null) return null;
  const observed = Number(normalized);
  return Number.isFinite(observed) ? observed : null;
}

function bigQuerySample(rows: Array<Record<string, unknown>>): unknown[] {
  return rows.map((row) => {
    const value = bigQueryValue(row.row);
    if (typeof value === "string") {
      try {
        return JSON.parse(value) as unknown;
      } catch {
        return value;
      }
    }
    return value;
  });
}

async function evaluateBigQuery(
  client: BigQueryPostLoadClient,
  config: JsonObject,
  check: QualityCheckRow,
  stream: { namespace: string; stream: string },
  renames: Record<string, string>,
  signal?: AbortSignal,
): Promise<QualityEvaluation> {
  const table = bigQueryPostLoadTable(config, stream);
  const options = { signal, timeoutMs: connectorStatementTimeoutMs() };

  if (check.kind === "row_count") {
    const rows = await client.query(bigQueryRowCountSql(table), options);
    const observed = bigQueryNumber(rows[0]?.value) ?? 0;
    const passed = passes(check, observed);
    return {
      status: passed ? "passed" : "failed",
      observed,
      message: passed ? `row_count ${observed}` : checkMessage(check, observed),
      sample: null,
    };
  }

  if (check.kind === "freshness") {
    if (!check.column_name) throw new Error("freshness check requires a column");
    const column = renames[check.column_name] ?? check.column_name;
    const rows = await client.query(bigQueryFreshnessSql(table, column), options);
    const observed = bigQueryNumber(rows[0]?.value);
    const passed = passes(check, observed);
    return {
      status: passed ? "passed" : "failed",
      observed,
      message: passed ? `freshness ${observed?.toFixed(1)}s` : checkMessage(check, observed),
      sample: null,
    };
  }

  if (check.kind === "null_fraction") {
    if (!check.column_name) throw new Error("null_fraction check requires a column");
    const column = renames[check.column_name] ?? check.column_name;
    const rows = await client.query(bigQueryNullFractionSql(table, column), options);
    const observed = bigQueryNumber(rows[0]?.value);
    const passed = passes(check, observed);
    const sample = passed
      ? null
      : bigQuerySample(await client.query(bigQueryNullSampleSql(table, column), options));
    return {
      status: passed ? "passed" : "failed",
      observed,
      message: passed ? `null_fraction ${(observed! * 100).toFixed(2)}%` : checkMessage(check, observed),
      sample,
    };
  }

  const columns = columnsConfig(check, renames);
  if (columns.length === 0) throw new Error("duplicate_count check requires at least one column");
  const allowed = numberConfig(check.config, "max_duplicates") ?? 0;
  const rows = await client.query(bigQueryDuplicateCountSql(table, columns, allowed), options);
  const observed = bigQueryNumber(rows[0]?.value) ?? 0;
  const passed = passes(check, observed);
  const sample = passed
    ? null
    : bigQuerySample(await client.query(bigQueryDuplicateSampleSql(table, columns, allowed), options));
  return {
    status: passed ? "passed" : "failed",
    observed,
    message: passed ? `duplicate_count ${observed}` : checkMessage(check, observed),
    sample,
  };
}

async function openQualityBackend(input: QualityRunInput): Promise<QualityBackend> {
  if (input.destinationConnector === "destination-postgres") {
    const client = await connectPg(input.destinationConfig);
    const unbind = bindPgAbort(client, input.signal);
    return {
      async evaluate(check, stream, renames) {
        const table = destinationTableName(input.destinationConfig, stream);
        return evaluatePostgres(client, check, qualified(table.schema, table.table), renames);
      },
      async close() {
        unbind();
        await client.end().catch(() => undefined);
      },
    };
  }
  if (input.destinationConnector === "destination-bigquery") {
    const client = openBigQueryPostLoadClient(input.destinationConfig);
    return {
      async evaluate(check, stream, renames) {
        return evaluateBigQuery(client, input.destinationConfig, check, stream, renames, input.signal);
      },
      async close() {
        await client.close();
      },
    };
  }
  throw new ConnectorError(
    "config",
    `quality checks are not supported for destination "${input.destinationConnector}"`,
  );
}

export async function runQualityChecks(deps: QualityDeps, input: QualityRunInput): Promise<QualityRunSummary> {
  const renamesByStream = new Map<string, Record<string, string>>();
  for (const stream of input.streams) {
    renamesByStream.set(`${stream.namespace}\u0000${stream.stream}`, stream.columnRenames ?? {});
  }
  const checks = (await listEnabledQualityChecks(deps.db, input.connectionId)).filter((check) =>
    renamesByStream.has(`${check.namespace}\u0000${check.stream}`),
  );
  const summary: QualityRunSummary = { checks: checks.length, passed: 0, failed: 0, errors: 0, results: [] };
  if (checks.length === 0) return summary;
  if (input.signal?.aborted) throw new CancelledError();

  const backend = await openQualityBackend(input);
  try {
    for (const check of checks) {
      if (input.signal?.aborted) throw new CancelledError();
      const renames = renamesByStream.get(`${check.namespace}\u0000${check.stream}`) ?? {};
      let status: "passed" | "failed" | "error" = "error";
      let observed: number | null = null;
      let message = "";
      let sample: unknown = null;
      let previousGood: Date | null = null;
      try {
        previousGood = await lastPassedAt(deps.db, check.id);
        if (input.signal?.aborted) throw new CancelledError();
        const result = await backend.evaluate(
          check,
          { namespace: check.namespace, stream: check.stream },
          renames,
        );
        if (input.signal?.aborted) throw new CancelledError();
        status = result.status;
        observed = result.observed;
        message = result.message;
        sample = result.sample;
      } catch (error) {
        if (input.signal?.aborted || isCancelled(error)) throw new CancelledError();
        message = publicError(error);
      }
      if (input.signal?.aborted) throw new CancelledError();

      const lastGoodAt = status === "passed" ? new Date() : previousGood;
      const row = await deps.db.transaction(async (client) => {
        const inserted = await insertQualityResult(client, {
          workspaceId: input.workspaceId,
          checkId: check.id,
          jobId: input.jobId,
          status,
          observed,
          message,
          sample,
          lastGoodAt,
        });
        if (status !== "passed") {
          await emitEventSafe(
            client,
            {
              type: "quality.failed",
              workspaceId: input.workspaceId,
              connectionId: input.connectionId,
              jobId: input.jobId,
              data: {
                connection: { id: input.connectionId },
                check: {
                  id: check.id,
                  name: check.name,
                  kind: check.kind,
                  stream: check.stream,
                  namespace: check.namespace,
                },
                status,
                observed,
                message,
                last_good_at: lastGoodAt?.toISOString() ?? null,
              },
            },
            { savepoint: true },
          );
        }
        return inserted;
      });
      summary.results.push(row);
      if (status === "passed") summary.passed += 1;
      else if (status === "failed") summary.failed += 1;
      else summary.errors += 1;
      deps.log?.(
        status === "passed" ? "INFO" : "WARN",
        `quality ${check.stream}.${check.name}: ${status}${message ? ` (${message})` : ""}`,
      );
    }
    if (input.signal?.aborted) throw new CancelledError();
  } finally {
    await backend.close().catch(() => undefined);
  }
  return summary;
}
