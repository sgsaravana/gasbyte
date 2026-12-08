import type { Db } from "../db/client.ts";
import type { TransformModelRow, TransformResult, TransformRunRow } from "../db/transform-repo.ts";
import { createTransformRun, listEnabledTransformModels } from "../db/transform-repo.ts";
import type { JsonObject } from "../core/types.ts";
import { CancelledError, publicError } from "../core/errors.ts";
import { connectPg } from "../connectors/postgres/common.ts";
import { emitEventSafe } from "../db/event-repo.ts";

export interface TransformRunInput {
  workspaceId: string;
  connectionId: string;
  jobId: string | null;
  destinationConfig: JsonObject;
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

export async function runTransforms(deps: { db: Db }, input: TransformRunInput): Promise<TransformRunSummary> {
  const models = await listEnabledTransformModels(deps.db, input.connectionId);
  if (models.length === 0) return { models: 0, succeeded: 0, failed: 0, skipped: 0, run: null };
  if (input.signal?.aborted) throw new CancelledError();

  let ordered: TransformModelRow[];
  try {
    ordered = orderModels(models);
  } catch (error) {
    const message = publicError(error);
    const run = await deps.db.transaction(async (client) => {
      const created = await createTransformRun(client, {
        workspaceId: input.workspaceId,
        connectionId: input.connectionId,
        jobId: input.jobId,
        status: "failed",
        results: [],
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
          },
        },
        { savepoint: true },
      );
      return created;
    });
    return { models: models.length, succeeded: 0, failed: models.length, skipped: 0, run };
  }

  const startedAt = new Date();
  const results: TransformResult[] = [];
  let succeeded = 0;
  let failed = 0;
  let skipped = 0;
  let firstError: string | null = null;
  const client = await connectPg(input.destinationConfig);
  try {
    await client.query("select pg_advisory_lock(hashtext($1))", [`gasbyte:transforms:${input.connectionId}`]);
    for (const model of ordered) {
      if (input.signal?.aborted) throw new CancelledError();
      const dependencyFailure = model.depends_on.find((dependency) => {
        const result = results.find((entry) => entry.name === dependency);
        return !result || result.status !== "succeeded";
      });
      if (dependencyFailure) {
        skipped += 1;
        results.push({
          name: model.name,
          status: "skipped",
          duration_ms: 0,
          error: `dependency "${dependencyFailure}" did not succeed`,
        });
        input.log?.("WARN", `transform ${model.name}: skipped (${dependencyFailure} failed)`);
        continue;
      }

      const modelStart = Date.now();
      try {
        await client.query(model.sql);
        const durationMs = Date.now() - modelStart;
        succeeded += 1;
        results.push({ name: model.name, status: "succeeded", duration_ms: durationMs });
        input.log?.("INFO", `transform ${model.name}: succeeded in ${durationMs}ms`);
      } catch (error) {
        const message = publicError(error);
        failed += 1;
        firstError ??= `${model.name}: ${message}`;
        results.push({ name: model.name, status: "failed", duration_ms: Date.now() - modelStart, error: message });
        input.log?.("ERROR", `transform ${model.name}: failed (${message})`);
      }
    }
  } finally {
    await client.query("select pg_advisory_unlock(hashtext($1))", [`gasbyte:transforms:${input.connectionId}`]).catch(
      () => undefined,
    );
    await client.end().catch(() => undefined);
  }

  const status: TransformRunRow["status"] =
    failed === 0 && skipped === 0 ? "succeeded" : succeeded > 0 ? "partial" : "failed";
  const run = await deps.db.transaction(async (client) => {
    const created = await createTransformRun(client, {
      workspaceId: input.workspaceId,
      connectionId: input.connectionId,
      jobId: input.jobId,
      status,
      results,
      errorMessage: firstError,
      startedAt,
      durationMs: Date.now() - startedAt.getTime(),
    });
    if (status !== "succeeded") {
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
  return { models: models.length, succeeded, failed, skipped, run };
}
