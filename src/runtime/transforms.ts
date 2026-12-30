import type { Db } from "../db/client.ts";
import type { TransformModelRow, TransformResult, TransformRunRow } from "../db/transform-repo.ts";
import { createTransformRun, listEnabledTransformModels } from "../db/transform-repo.ts";
import type { TransformRunTrigger } from "../db/repo.ts";
import type { JsonObject } from "../core/types.ts";
import { CancelledError, ConnectorError, isCancelled, publicError } from "../core/errors.ts";
import { bindPgAbort, connectPg } from "../connectors/postgres/common.ts";
import { openBigQueryPostLoadClient } from "../connectors/bigquery/post-load.ts";
import { emitEventSafe } from "../db/event-repo.ts";
import { supportsPostLoad } from "./post-load.ts";
import {
  checkTransformModelStreamDependencies,
  type TransformStreamRef,
} from "./transform-dependencies.ts";

export interface TransformRunInput {
  workspaceId: string;
  connectionId: string;
  jobId: string | null;
  trigger?: TransformRunTrigger;
  /** Run these model names plus their declared upstream dependency closure. */
  targets?: string[];
  destinationConnector: string;
  destinationConfig: JsonObject;
  /** Present for partial-stream syncs; models reading only these fresh streams may run. */
  streamScope?: {
    allStreams: TransformStreamRef[];
    freshStreams: TransformStreamRef[];
  };
  signal?: AbortSignal;
  log?: (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string) => void;
}

export interface TransformRunSummary {
  models: number;
  succeeded: number;
  failed: number;
  skipped: number;
  run: TransformRunRow | null;
}

/**
 * Reject empty or multi-statement models. Allows one trailing semicolon and skips
 * quoted strings, dollar-quoted bodies, and comments while scanning.
 */
export function assertSingleSqlStatement(sql: string): void {
  const multiple = "transform models may contain only one SQL statement";
  let index = 0;
  let sawCode = false;
  let completedStatements = 0;
  const length = sql.length;

  while (index < length) {
    const char = sql[index]!;
    const next = sql[index + 1];

    if (char === "-" && next === "-") {
      index += 2;
      while (index < length && sql[index] !== "\n") index += 1;
      continue;
    }
    if (char === "/" && next === "*") {
      index += 2;
      let depth = 1;
      while (index < length && depth > 0) {
        if (sql[index] === "/" && sql[index + 1] === "*") {
          depth += 1;
          index += 2;
        } else if (sql[index] === "*" && sql[index + 1] === "/") {
          depth -= 1;
          index += 2;
        } else {
          index += 1;
        }
      }
      if (depth > 0) throw new ConnectorError("config", "transform SQL has an unterminated block comment");
      continue;
    }
    if (char === "'" || char === '"') {
      sawCode = true;
      index += 1;
      while (index < length) {
        const current = sql[index];
        if (current === char) {
          if (sql[index + 1] === char) {
            index += 2;
            continue;
          }
          index += 1;
          break;
        }
        index += 1;
      }
      continue;
    }
    if (char === "$") {
      const match = /^\$[A-Za-z_][A-Za-z0-9_]*\$|^\$\$/.exec(sql.slice(index));
      if (match) {
        sawCode = true;
        const tag = match[0];
        const end = sql.indexOf(tag, index + tag.length);
        if (end === -1) throw new ConnectorError("config", "transform SQL has an unterminated dollar-quoted string");
        index = end + tag.length;
        continue;
      }
    }
    if (char === ";") {
      if (sawCode) {
        completedStatements += 1;
        sawCode = false;
      } else if (completedStatements > 0) {
        throw new ConnectorError("config", multiple);
      }
      index += 1;
      continue;
    }
    if (!/\s/.test(char)) {
      if (completedStatements > 0) throw new ConnectorError("config", multiple);
      sawCode = true;
    }
    index += 1;
  }

  if (sawCode) completedStatements += 1;
  if (completedStatements === 0) throw new ConnectorError("config", "transform model SQL is empty");
  if (completedStatements > 1) throw new ConnectorError("config", multiple);
}

function orderModels(models: TransformModelRow[]): TransformModelRow[] {
  const byName = new Map(models.map((model) => [model.name, model]));
  const visiting = new Set<string>();
  const visited = new Set<string>();
  const ordered: TransformModelRow[] = [];

  const visit = (model: TransformModelRow): void => {
    if (visited.has(model.name)) return;
    if (visiting.has(model.name)) throw new Error(`transform dependency cycle at "${model.name}"`);
    visiting.add(model.name);
    for (const dependency of model.depends_on) {
      const target = byName.get(dependency);
      if (!target) throw new Error(`transform "${model.name}" depends on missing model "${dependency}"`);
      visit(target);
    }
    visiting.delete(model.name);
    visited.add(model.name);
    ordered.push(model);
  };

  for (const model of models) visit(model);
  return ordered;
}

interface TransformExecutor {
  run(sql: string): Promise<void>;
  release(): Promise<void>;
}

async function acquireControlPlaneTransformLock(
  db: Db,
  connectionId: string,
): Promise<{ release(): Promise<void> } | null> {
  const client = await db.pool.connect();
  const key = `gasbyte:transforms:${connectionId}`;
  try {
    const lock = await client.query<{ locked: boolean }>("select pg_try_advisory_lock(hashtext($1)) as locked", [key]);
    if (!lock.rows[0]?.locked) {
      client.release();
      return null;
    }
  } catch (error) {
    client.release();
    throw error;
  }
  return {
    async release() {
      let destroy = false;
      try {
        await client.query("select pg_advisory_unlock(hashtext($1))", [key]);
      } catch {
        destroy = true;
      }
      client.release(destroy ? true : undefined);
    },
  };
}

async function openPostgresTransformExecutor(
  input: TransformRunInput,
  statementTimeoutMs: number,
): Promise<TransformExecutor> {
  const client = await connectPg(input.destinationConfig, { statementTimeoutMs });
  const unbind = bindPgAbort(client, input.signal);
  const lockKey = `gasbyte:transforms:${input.connectionId}`;
  let locked = false;
  try {
    if (input.signal?.aborted) throw new CancelledError();
    await client.query("select set_config('statement_timeout', $1, false)", [String(statementTimeoutMs)]);
    if (input.signal?.aborted) throw new CancelledError();
    const lock = await client.query<{ locked: boolean }>(
      "select pg_try_advisory_lock(hashtext($1)) as locked",
      [lockKey],
    );
    if (!lock.rows[0]?.locked) {
      throw new ConnectorError("transient", "another transform run is already active for this connection");
    }
    locked = true;
  } catch (error) {
    unbind();
    if (locked) {
      await client.query("select pg_advisory_unlock(hashtext($1))", [lockKey]).catch(() => undefined);
    }
    await client.end().catch(() => undefined);
    throw error;
  }
  return {
    async run(sql) {
      await client.query(sql);
    },
    async release() {
      unbind();
      if (locked) {
        await client.query("select pg_advisory_unlock(hashtext($1))", [lockKey]).catch(() => undefined);
      }
      await client.end().catch(() => undefined);
    },
  };
}

async function openBigQueryTransformExecutor(
  db: Db,
  input: TransformRunInput,
  statementTimeoutMs: number,
): Promise<TransformExecutor> {
  if (input.signal?.aborted) throw new CancelledError();
  const lock = await acquireControlPlaneTransformLock(db, input.connectionId);
  if (!lock) {
    throw new ConnectorError("transient", "another transform run is already active for this connection");
  }
  try {
    if (input.signal?.aborted) throw new CancelledError();
    const client = openBigQueryPostLoadClient(input.destinationConfig);
    return {
      async run(sql) {
        await client.query(sql, { signal: input.signal, timeoutMs: statementTimeoutMs });
      },
      async release() {
        try {
          await client.close();
        } finally {
          await lock.release();
        }
      },
    };
  } catch (error) {
    await lock.release();
    throw error;
  }
}

async function openTransformExecutor(
  deps: { db: Db },
  input: TransformRunInput,
  statementTimeoutMs: number,
): Promise<TransformExecutor> {
  if (input.destinationConnector === "destination-postgres") {
    return openPostgresTransformExecutor(input, statementTimeoutMs);
  }
  if (input.destinationConnector === "destination-bigquery") {
    return openBigQueryTransformExecutor(deps.db, input, statementTimeoutMs);
  }
  throw new ConnectorError(
    "config",
    `transforms are not supported for destination "${input.destinationConnector}"`,
  );
}

async function recordFailedTransformRun(
  deps: { db: Db },
  input: TransformRunInput,
  trigger: TransformRunTrigger,
  message: string,
  results: TransformResult[],
  failedCount: number,
): Promise<TransformRunSummary> {
  const run = await deps.db.transaction(async (client) => {
    const created = await createTransformRun(client, {
      workspaceId: input.workspaceId,
      connectionId: input.connectionId,
      jobId: input.jobId,
      trigger,
      status: "failed",
      results,
      errorMessage: message,
      startedAt: new Date(),
      durationMs: 0,
    });
    await emitEventSafe(
      client,
      {
        type: "transform.run_failed",
        workspaceId: input.workspaceId,
        connectionId: input.connectionId,
        jobId: input.jobId,
        data: {
          connection: { id: input.connectionId },
          run: { id: created.id, status: created.status },
          error: message,
          ...(results.length > 0
            ? {
                failed: results.map((result) => ({
                  name: result.name,
                  status: result.status,
                  error: result.error ?? null,
                })),
              }
            : {}),
        },
      },
      { savepoint: true },
    );
    return created;
  });
  return { models: failedCount, succeeded: 0, failed: failedCount, skipped: 0, run };
}

function dependencyClosure(
  models: TransformModelRow[],
  roots: string[],
): TransformModelRow[] | null {
  const byName = new Map(models.map((model) => [model.name, model]));
  const closure = new Set<string>();
  const include = (name: string): boolean => {
    const model = byName.get(name);
    if (!model) return false;
    if (closure.has(name)) return true;
    closure.add(name);
    for (const dependency of model.depends_on) {
      if (!include(dependency)) return false;
    }
    return true;
  };
  for (const root of roots) {
    if (!include(root)) return null;
  }
  return models.filter((model) => closure.has(model.name));
}

export async function runTransforms(deps: { db: Db }, input: TransformRunInput): Promise<TransformRunSummary> {
  const trigger: TransformRunTrigger = input.trigger ?? (input.jobId ? "sync" : "manual");
  const enabledModels = await listEnabledTransformModels(deps.db, input.connectionId);
  if (enabledModels.length === 0) return { models: 0, succeeded: 0, failed: 0, skipped: 0, run: null };
  if (input.signal?.aborted) throw new CancelledError();
  if (!supportsPostLoad(input.destinationConnector)) {
    throw new ConnectorError(
      "config",
      `transforms are not supported for destination "${input.destinationConnector}"`,
    );
  }

  const plannedSkip = new Map<string, string>();
  let selectedModels: TransformModelRow[];
  if (input.targets && input.targets.length > 0) {
    const requested = [...new Set(input.targets)];
    const missing = requested.filter((name) => !enabledModels.some((model) => model.name === name));
    if (missing.length > 0) {
      const results: TransformResult[] = missing.map((name) => ({
        name,
        status: "failed",
        duration_ms: 0,
        error: `transform "${name}" not found or disabled`,
      }));
      return recordFailedTransformRun(
        deps,
        input,
        trigger,
        results.map((result) => result.error!).join("; "),
        results,
        requested.length,
      );
    }
    const closure = dependencyClosure(enabledModels, requested);
    if (!closure) {
      // Missing dependencies are resolved below by orderModels with a precise cycle/missing error.
      selectedModels = enabledModels.filter((model) => requested.includes(model.name));
    } else {
      selectedModels = closure;
    }
  } else if (trigger === "sync") {
    const rootModels = enabledModels.filter((model) => model.run_after_sync);
    if (rootModels.length === 0) {
      return { models: 0, succeeded: 0, failed: 0, skipped: 0, run: null };
    }
    const closure = dependencyClosure(
      enabledModels,
      rootModels.map((model) => model.name),
    );
    selectedModels = closure ?? rootModels;
    for (const model of selectedModels) {
      if (!model.run_after_sync) {
        plannedSkip.set(model.name, "model is not configured to run after sync");
      }
    }
  } else {
    selectedModels = enabledModels;
  }

  let ordered: TransformModelRow[];
  try {
    ordered = orderModels(selectedModels);
  } catch (error) {
    const message = publicError(error);
    return recordFailedTransformRun(
      deps,
      input,
      trigger,
      message,
      [],
      selectedModels.length,
    );
  }

  const startedAt = new Date();
  const results: TransformResult[] = [];
  let succeeded = 0;
  let failed = 0;
  let skipped = 0;
  let firstError: string | null = null;
  if (input.streamScope) {
    const checks = checkTransformModelStreamDependencies(
      ordered.map((model) => ({
        name: model.name,
        sql: model.sql,
        depends_on: model.depends_on,
      })),
      {
        destinationConnector: input.destinationConnector,
        destinationConfig: input.destinationConfig,
        allStreams: input.streamScope.allStreams,
        freshStreams: input.streamScope.freshStreams,
      },
    );
    for (const model of ordered) {
      if (plannedSkip.has(model.name)) continue;
      const check = checks.get(model.name);
      if (check?.skipReason) {
        plannedSkip.set(model.name, check.skipReason);
      }
    }
  }
  for (const model of ordered) {
    if (plannedSkip.has(model.name)) continue;
    const blockedDependency = model.depends_on.find((dependency) => plannedSkip.has(dependency));
    if (blockedDependency) {
      plannedSkip.set(model.name, `dependency "${blockedDependency}" skipped`);
    }
  }
  const runnableModels = ordered.filter((model) => !plannedSkip.has(model.name));
  const configuredTimeout = Number(process.env.GASBYTE_TRANSFORM_STATEMENT_TIMEOUT_MS ?? 300_000);
  const statementTimeoutMs =
    Number.isFinite(configuredTimeout) && configuredTimeout > 0 ? Math.floor(configuredTimeout) : 300_000;
  const executor =
    runnableModels.length > 0 ? await openTransformExecutor(deps, input, statementTimeoutMs) : null;
  try {
    for (const model of ordered) {
      if (input.signal?.aborted) throw new CancelledError();
      const plannedReason = plannedSkip.get(model.name);
      if (plannedReason) {
        skipped += 1;
        results.push({
          name: model.name,
          status: "skipped",
          duration_ms: 0,
          error: plannedReason,
        });
        input.log?.("WARN", `transform ${model.name}: skipped (${plannedReason})`);
        continue;
      }
      const dependencyFailure = model.depends_on.find((dependency) => {
        const result = results.find((entry) => entry.name === dependency);
        return !result || result.status !== "succeeded";
      });
      if (dependencyFailure) {
        const dependencyResult = results.find((entry) => entry.name === dependencyFailure);
        const reason =
          dependencyResult?.status === "skipped"
            ? `dependency "${dependencyFailure}" skipped`
            : `dependency "${dependencyFailure}" did not succeed`;
        skipped += 1;
        results.push({
          name: model.name,
          status: "skipped",
          duration_ms: 0,
          error: reason,
        });
        input.log?.("WARN", `transform ${model.name}: skipped (${reason})`);
        continue;
      }

      const modelStart = Date.now();
      try {
        assertSingleSqlStatement(model.sql);
        await executor!.run(model.sql);
        if (input.signal?.aborted) throw new CancelledError();
        const durationMs = Date.now() - modelStart;
        succeeded += 1;
        results.push({ name: model.name, status: "succeeded", duration_ms: durationMs });
        input.log?.("INFO", `transform ${model.name}: succeeded in ${durationMs}ms`);
      } catch (error) {
        if (input.signal?.aborted || isCancelled(error)) throw new CancelledError();
        const message = publicError(error);
        failed += 1;
        firstError ??= `${model.name}: ${message}`;
        results.push({ name: model.name, status: "failed", duration_ms: Date.now() - modelStart, error: message });
        input.log?.("ERROR", `transform ${model.name}: failed (${message})`);
      }
    }
    if (input.signal?.aborted) throw new CancelledError();
  } catch (error) {
    if (isCancelled(error)) throw error;
    if (input.signal?.aborted) throw new CancelledError();
    throw error;
  } finally {
    await executor?.release().catch(() => undefined);
  }

  const status: TransformRunRow["status"] =
    failed === 0 ? (skipped === 0 ? "succeeded" : "partial") : succeeded > 0 ? "partial" : "failed";
  const run = await deps.db.transaction(async (client) => {
    const created = await createTransformRun(client, {
      workspaceId: input.workspaceId,
      connectionId: input.connectionId,
      jobId: input.jobId,
      trigger,
      status,
      results,
      errorMessage: firstError,
      startedAt,
      durationMs: Date.now() - startedAt.getTime(),
    });
    if (failed > 0) {
      await emitEventSafe(
        client,
        {
          type: "transform.run_failed",
          workspaceId: input.workspaceId,
          connectionId: input.connectionId,
          jobId: input.jobId,
          data: {
            connection: { id: input.connectionId },
            run: { id: created.id, status: created.status },
            failed: results
              .filter((result) => result.status !== "succeeded")
              .map((result) => ({
                name: result.name,
                status: result.status,
                error: result.error ?? null,
              })),
          },
        },
        { savepoint: true },
      );
    }
    return created;
  });
  return { models: selectedModels.length, succeeded, failed, skipped, run };
}
