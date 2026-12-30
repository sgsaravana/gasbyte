import type { Db } from "../db/client.ts";
import type { ConnectionBundle, JobRow, LeaseFence, StreamConfigRow } from "../db/repo.ts";
import {
  getConnectionBundle,
  loadSecrets,
  loadStates,
  saveCdcStatus,
  saveState,
  updateStreamSchema,
} from "../db/repo.ts";
import type { ConfiguredStream, ConnectorContext, JsonObject, JsonValue, ReadBatch, StreamState } from "../core/types.ts";
import { ConnectorError, CancelledError, classifyError, isCancelled, publicError } from "../core/errors.ts";
import {
  destinationStream,
  findStream,
  normalizeSchema,
  renameRecordData,
  streamDisplayName,
  validateConfiguredStream,
} from "../core/catalog.ts";
import { isDeepStrictEqual } from "node:util";
import { jsonBatchByteLength, toJsonObject } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import {
  collectSecretValues,
  hashRecordFields,
  redact,
  resolveSecretRefs,
  type SecretLookup,
} from "../core/crypto.ts";
import type { SecretBox } from "../core/crypto.ts";
import { getDestinationConnector, resolveSourceConnector } from "../connectors/registry.ts";
import { maybeCheckSchema } from "./schema.ts";
import { mapLimit, prefetch } from "./concurrency.ts";
import { assertCdcStreamCount, resolveStreamConcurrency } from "./connection-budget.ts";
import type { BlobStore } from "./blob-store.ts";
import { runQualityChecks, type QualityRunSummary } from "./quality.ts";
 import { runTransforms, type TransformRunSummary } from "./transforms.ts";
 import { supportsPostLoad, unsupportedPostLoadMessage } from "./post-load.ts";
import {
  getPayloadTransform,
  listConnectionStreamTransformations,
} from "../db/payload-transform-repo.ts";
import type { PayloadTransformRow } from "../db/payload-transform-repo.ts";
import {
  applyRecordTransformation,
  createTransformExecutionTrace,
  resolveTransformHeaders,
  serializeTransformDiagnostics,
  type TransformExecutionTrace,
  type TransformRuntime,
} from "./payload-transforms.ts";
import { recordPayloadTransformExecution } from "../db/payload-transform-execution-repo.ts";

export interface SyncProgress {
  /** Records committed to the destination by this attempt. */
  done: number;
  /** Records the attempt expects to read; null when any stream cannot be counted. */
  total: number | null;
}

export interface EngineDeps {
  db: Db;
  secretBox: SecretBox;
  logger?: (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string) => void;
  batchSize?: number;
  streamConcurrency?: number;
  prefetchBatches?: number;
  blobs?: BlobStore;
  stateBlobThreshold?: number;
  piiSalt?: string;
  fence?: LeaseFence;
  onProgress?: (progress: SyncProgress) => void;
  hooks?: {
    afterBatch?: (info: { stream: string; records: number; state: StreamState | null }) => Promise<void>;
  };
}

interface SyncTarget {
  stream: ConfiguredStream;
  /** The same stream with selected keys, primary key and cursor renamed for the destination. */
  destination: ConfiguredStream;
  columnRenames: Record<string, string>;
  hasColumnRenames: boolean;
  label: string;
  hashedFields: string[];
  /** `hashedFields` translated to destination column names; applied after transformation. */
  destinationHashedFields: string[];
  transformation: TransformRuntime | null;
  transformHeaders: Record<string, string> | null;
}

export interface AttemptResult {
  status: "succeeded" | "failed" | "cancelled";
  records: number;
  bytes: number;
  batches: number;
  errorClass?: string;
  retryable?: boolean;
  message?: string;
  transformations?: TransformRunSummary;
  quality?: QualityRunSummary;
}

export async function resolveConnectionConfigs(
  deps: EngineDeps,
  bundle: ConnectionBundle,
): Promise<{
  sourceConfig: JsonObject;
  destinationConfig: JsonObject;
  lookup: SecretLookup;
  secretValues: string[];
}> {
  const secrets = await loadSecrets(deps.db, bundle.connection.workspace_id);
  const decrypted = new Map<string, string>();
  for (const [name, encrypted] of secrets) {
    try {
      decrypted.set(name, deps.secretBox.decrypt(encrypted));
    } catch {
      throw new ConnectorError("config", `secret "${name}" cannot be decrypted with the current key`);
    }
  }
  const lookup: SecretLookup = (name) => decrypted.get(name) ?? null;
  const sourceConfig = toJsonObject(resolveSecretRefs(bundle.source.config as JsonValue, lookup));
  const destinationConfig = toJsonObject(resolveSecretRefs(bundle.destination.config as JsonValue, lookup));
  const secretValues = [
    ...collectSecretValues(sourceConfig),
    ...collectSecretValues(destinationConfig),
    ...decrypted.values(),
  ];
  return { sourceConfig, destinationConfig, lookup, secretValues };
}

export function streamFromRow(row: StreamConfigRow): ConfiguredStream {
  return {
    name: row.stream,
    namespace: row.namespace,
    jsonSchema: row.schema,
    primaryKey: row.primary_keys.length > 0 ? [row.primary_keys] : [],
    cursor: row.cursor_field,
    selectedFields: row.selected_fields,
    columnRenames: row.column_renames,
    isResumable: row.is_resumable,
    hashedFields: row.hashed_fields,
    deleteMode: row.delete_mode,
    syncMode: { read: row.read_mode, write: row.write_mode },
  };
}

export async function runSync(
  deps: EngineDeps,
  job: JobRow,
  signal: AbortSignal,
): Promise<AttemptResult> {
  const started = Date.now();
  let records = 0;
  let bytes = 0;
  let batches = 0;
  let streamCount = 0;
  let failedStream: string | undefined;
  let secretValues: string[] = [];
  let progressTotal = 0;
  let progressUnknown = false;

  const send = (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string): void => {
    deps.logger?.(level, redact(message, secretValues));
  };
  const reportProgress = (): void => {
    deps.onProgress?.({ done: records, total: progressUnknown ? null : progressTotal });
  };

  const recordTransformationExecution = async (
    target: SyncTarget,
    trace: TransformExecutionTrace,
    inputRows: number,
    startedAt: number,
    error: unknown | null,
  ): Promise<void> => {
    const transformation = target.transformation;
    if (!transformation) return;
    try {
      await recordPayloadTransformExecution(deps.db, {
        workspaceId: job.workspace_id,
        connectionId: job.connection_id,
        jobId: job.id,
        transformId: transformation.definition.id,
        transformName: transformation.definition.name,
        namespace: target.stream.namespace,
        stream: target.stream.name,
        mode: transformation.binding.mode,
        status: error === null ? "succeeded" : isCancelled(error) ? "cancelled" : "failed",
        jobAttempt: job.attempts,
        inputRows,
        matchedRows: trace.matchedRows,
        transformedRows: trace.transformedRows,
        skippedRows: Math.max(0, inputRows - trace.matchedRows),
        requests: trace.requests,
        attempts: trace.attempts,
        retries: Math.max(0, trace.attempts - trace.requests),
        rateLimitHits: trace.rateLimitHits,
        statusCode: trace.statusCode,
        durationMs: Date.now() - startedAt,
        errorMessage:
          error === null
            ? null
            : isCancelled(error)
              ? "cancelled"
              : redact(publicError(error), secretValues),
        diagnostics:
          error === null ? null : serializeTransformDiagnostics(error, secretValues) ?? null,
      });
    } catch (historyError) {
      send(
        "WARN",
        `stream ${target.label}: failed to record transformation history: ${publicError(historyError)}`,
      );
    }
  };

  try {
    let bundle = await getConnectionBundle(deps.db, job.workspace_id, job.connection_id);
    if (!bundle) throw new ConnectorError("config", "connection no longer exists");
    if (bundle.connection.status !== "active") throw new ConnectorError("config", "connection is paused");

    const resolved = await resolveConnectionConfigs(deps, bundle);
    secretValues = resolved.secretValues;
    const source = await resolveSourceConnector(deps.db, bundle.source.connector);
    const destination = getDestinationConnector(bundle.destination.connector);
    if (!source.countRecords) progressUnknown = true;

    const checked = await maybeCheckSchema({ db: deps.db }, bundle, () => source.discover(resolved.sourceConfig));
    bundle = checked.bundle;
    if (checked.evaluation?.status === "applied") {
      send("INFO", `schema applied automatically: ${checked.evaluation.diff.changes.length} changes`);
    }
    send("INFO", `starting sync ${bundle.connection.name}: ${bundle.source.name} -> ${bundle.destination.name}`);

    const states = await loadStates(deps.db, bundle.connection.id, deps.blobs);
    const requestedStreams = job.streams;
    const allSelected = bundle.streams.filter((row) => row.selected);
    const selected = allSelected.filter(
      (row) =>
        !requestedStreams ||
        requestedStreams.some(
          (entry) => entry.namespace === row.namespace && entry.stream === row.stream,
        ),
    );
    if (selected.length === 0) throw new ConnectorError("config", "connection has no selected streams");
    const partialStreamRun = selected.length < allSelected.length;

    const streamTransformations = await listConnectionStreamTransformations(
      deps.db,
      bundle.connection.id,
    );
    const transformationByStream = new Map(
      streamTransformations.map((row) => [`${row.namespace}\u0000${row.stream}`, row]),
    );
    const selectedTransformationIds = new Set(
      selected
        .map((row) => transformationByStream.get(`${row.namespace}\u0000${row.stream}`)?.transform_id)
        .filter((id): id is string => id !== undefined),
    );
    const transformDefinitions = new Map<string, PayloadTransformRow | null>();
    for (const transformId of selectedTransformationIds) {
      transformDefinitions.set(
        transformId,
        await getPayloadTransform(deps.db, job.workspace_id, transformId),
      );
    }

    const targets = selected.map((row): SyncTarget => {
      const stream = streamFromRow(row);
      validateConfiguredStream(stream);
      const discovered = bundle.connection.discovered_catalog
        ? findStream(bundle.connection.discovered_catalog, stream.namespace, stream.name)
        : undefined;
      if (discovered && !discovered.supportedReadModes.includes(stream.syncMode.read)) {
        throw new ConnectorError("config", `source does not support ${stream.syncMode.read} for ${streamKey(stream.namespace, stream.name)}`);
      }
      const renames = stream.columnRenames ?? {};
      const binding = transformationByStream.get(`${row.namespace}\u0000${row.stream}`);
      let transformation: TransformRuntime | null = null;
      if (binding) {
        const definition = transformDefinitions.get(binding.transform_id);
        if (!definition) {
          throw new ConnectorError(
            "config",
            `transformation bound to ${streamKey(stream.namespace, stream.name)} no longer exists`,
          );
        }
        if (!definition.enabled) {
          throw new ConnectorError(
            "config",
            `transformation "${definition.name}" is disabled but still bound to ${streamKey(stream.namespace, stream.name)}`,
          );
        }
        transformation = { definition, binding };
      }
      const sourceHashed = stream.hashedFields ?? [];
      return {
        stream,
        destination: destinationStream(stream),
        columnRenames: renames,
        hasColumnRenames: Object.keys(renames).length > 0,
        label: streamKey(stream.namespace, stream.name),
        hashedFields: sourceHashed,
        destinationHashedFields: sourceHashed.map((field) => renames[field] ?? field),
        transformation,
        transformHeaders: null,
      };
    });

    for (const target of targets) {
      if (!target.transformation) continue;
      const headers = resolveTransformHeaders(target.transformation.definition, resolved.lookup);
      target.transformHeaders = headers;
      secretValues.push(...Object.values(headers));
      send(
        "INFO",
        `stream ${target.label}: payload transformation "${target.transformation.definition.name}" enabled (${target.transformation.binding.mode})`,
      );
    }

    // Reject two streams that resolve to the same destination before any truncate or write.
    if (destination.resolveTarget) {
      const seenTargets = new Map<string, string>();
      for (const target of targets) {
        const resolvedTarget = destination.resolveTarget(resolved.destinationConfig, target.destination);
        const previous = seenTargets.get(resolvedTarget);
        if (previous !== undefined) {
          throw new ConnectorError(
            "config",
            `streams ${previous} and ${target.label} both resolve to destination target "${resolvedTarget}"`,
          );
        }
        seenTargets.set(resolvedTarget, target.label);
      }
    }

    const piiSalt = deps.piiSalt ?? process.env.GASBYTE_PII_SALT ?? bundle.connection.workspace_id;

    // Overwrite truncates at beginStream, so a resumed full refresh would leave a hole.
    // Restart such streams from the beginning on every attempt.
    const streamStates = new Map(states);
    for (const target of targets) {
      if (
        target.stream.syncMode.read === "full_refresh" &&
        (target.stream.syncMode.write === "overwrite" ||
          target.stream.syncMode.write === "overwrite_deduped")
      ) {
        streamStates.delete(streamDisplayName(target.stream));
      }
    }

    const requestedStreamConcurrency =
      deps.streamConcurrency ?? Number(process.env.GASBYTE_STREAM_CONCURRENCY ?? 4);
    const connectionBudgets = [
      source.connectionBudget?.(resolved.sourceConfig),
      destination.connectionBudget?.(resolved.destinationConfig),
    ];
    const streamConcurrency = resolveStreamConcurrency(requestedStreamConcurrency, connectionBudgets);
    if (source.spec.capabilities.cdc) assertCdcStreamCount(selected.length, connectionBudgets);
    const defaultStreamConcurrency = Math.max(
      1,
      Math.min(Number.isFinite(requestedStreamConcurrency) ? requestedStreamConcurrency : 4, 32),
    );
    if (streamConcurrency !== defaultStreamConcurrency) {
      send(
        "INFO",
        `stream concurrency set to ${streamConcurrency} by the connector max_connections budget`,
      );
    }
    const requestedPrefetch = deps.prefetchBatches ?? Number(process.env.GASBYTE_PREFETCH_BATCHES ?? 1);
    const prefetchBatches = Number.isFinite(requestedPrefetch)
      ? Math.max(0, Math.min(Math.floor(requestedPrefetch), 8))
      : 1;
    // CDC already streams commit-sized batches; reading ahead would keep the
    // replication connection open longer without improving destination writes.
    const prefetchDepth = source.spec.capabilities.cdc ? 0 : prefetchBatches;
    const streamAbort = new AbortController();
    const streamSignal = AbortSignal.any([signal, streamAbort.signal]);
    let failedError: unknown;

    const runTargets = async (targets: SyncTarget[]): Promise<void> => {
      const labels = targets.map((target) => target.label);
      const begun: SyncTarget[] = [];
      const ctx: ConnectorContext = {
        signal: streamSignal,
        logger: (level, message, extra) =>
          send(level, extra ? `${message} ${JSON.stringify(extra)}` : message),
        batchSize: deps.batchSize,
      };
      try {
        if (streamSignal.aborted) throw new CancelledError();
        for (const target of targets) {
          if (streamSignal.aborted) throw new CancelledError();
          const streamState = streamStates.get(streamDisplayName(target.stream));
          let total: number | null = null;
          if (source.countRecords) {
            try {
              total = await source.countRecords(
                resolved.sourceConfig,
                target.stream,
                streamState,
                ctx,
              );
            } catch (error) {
              if (isCancelled(error)) throw error;
              send(
                "DEBUG",
                `stream ${target.label}: record count unavailable: ${publicError(error)}`,
              );
            }
          }
          if (total === null) progressUnknown = true;
          else progressTotal += total;
          reportProgress();
          const totalText =
            total === null
              ? "record count unavailable"
              : `${total.toLocaleString()} record${total === 1 ? "" : "s"}`;
          send(
            "INFO",
            `stream ${target.label}: starting ${target.stream.syncMode.read}/${target.stream.syncMode.write} (${totalText})`,
          );
          await destination.beginStream(resolved.destinationConfig, target.destination, ctx, { reset: true });
          begun.push(target);
        }

        const targetsByKey = new Map(targets.map((target) => [target.label, target]));
        const resolveTarget = (batch: ReadBatch): SyncTarget => {
          if (batch.stream) {
            const target = targetsByKey.get(streamKey(batch.stream.namespace, batch.stream.name));
            if (!target) {
              throw new ConnectorError(
                "platform",
                `source returned a batch for unselected stream ${streamKey(batch.stream.namespace, batch.stream.name)}`,
              );
            }
            return target;
          }
          if (targets.length === 1) return targets[0]!;
          throw new ConnectorError("platform", "source returned a batch without a stream for a multi-stream read");
        };

        const sourceBatches = source.read(
          resolved.sourceConfig,
          targets.map((target) => target.stream),
          streamStates,
          ctx,
        );
        for await (const batch of prefetch(sourceBatches, prefetchDepth)) {
          if (streamSignal.aborted) throw new CancelledError();
          const target = resolveTarget(batch);
          const { stream, label } = target;
          if (batch.schema) {
            const nextSchema = normalizeSchema(batch.schema);
            stream.jsonSchema = nextSchema;
            validateConfiguredStream(stream);
            await updateStreamSchema(
              deps.db,
              bundle.connection.id,
              stream.namespace,
              stream.name,
              nextSchema,
              stream.isResumable,
            );
            // Re-run DDL so new columns exist before this transaction's records land.
            target.destination = destinationStream(stream);
            await destination.beginStream(resolved.destinationConfig, target.destination, ctx, { reset: false });
            send("INFO", `stream ${label}: schema evolved`);
          }
          if (batch.records.length > 0) {
            const destinationRecords = target.hasColumnRenames
              ? batch.records.map((record) => ({
                  ...record,
                  data: renameRecordData(record.data, target.columnRenames),
                }))
              : batch.records;
            let transformedRecords = destinationRecords;
            if (target.transformation) {
              const trace = createTransformExecutionTrace();
              const startedAt = Date.now();
              try {
                transformedRecords = await applyRecordTransformation(
                  target.transformation,
                  destinationRecords,
                  {
                    signal: streamSignal,
                    lookup: resolved.lookup,
                    ...(target.transformHeaders
                      ? { resolvedHeaders: target.transformHeaders }
                      : {}),
                    trace,
                  },
                );
              } catch (error) {
                await recordTransformationExecution(
                  target,
                  trace,
                  batch.records.length,
                  startedAt,
                  error,
                );
                throw error;
              }
              await recordTransformationExecution(
                target,
                trace,
                batch.records.length,
                startedAt,
                null,
              );
              send(
                "INFO",
                `stream ${label}: payload transformation "${target.transformation.definition.name}" applied to ${transformedRecords.length} records`,
              );
            }
            if (target.destinationHashedFields.length > 0) {
              for (const record of transformedRecords) {
                hashRecordFields(record.data, target.destinationHashedFields, piiSalt);
              }
            }
            await destination.writeBatch(resolved.destinationConfig, target.destination, transformedRecords, ctx);
            batches += 1;
            records += batch.records.length;
            bytes += jsonBatchByteLength(batch.records);
            reportProgress();
            send("INFO", `stream ${label}: committed ${batch.records.length} records`);
          }
          if (batch.state) {
            const stateKey = streamDisplayName(stream);
            const previous = states.get(stateKey);
            if (!previous || !isDeepStrictEqual(previous, batch.state)) {
              await saveState(deps.db, bundle.connection.id, stream.namespace, stream.name, batch.state, {
                blobs: deps.blobs,
                thresholdBytes: deps.stateBlobThreshold,
                fence: deps.fence,
              });
              states.set(stateKey, batch.state);
            }
            await ctx.onStateCommitted?.(batch.state);
          }
          if (batch.stats) {
            await saveCdcStatus(deps.db, bundle.connection.id, stream.namespace, stream.name, {
              slot: batch.stats.slot,
              lastLsn: batch.stats.lsn,
              lagSeconds: batch.stats.lagSeconds,
            });
          }
          await deps.hooks?.afterBatch?.({
            stream: label,
            records: batch.records.length,
            state: batch.state,
          });
        }

        for (const target of targets) {
          streamCount += 1;
          send("INFO", `stream ${target.label}: complete`);
        }
      } catch (error) {
        if (!failedError) {
          failedError = error;
          failedStream = begun.at(-1)?.label ?? labels[0];
          streamAbort.abort();
        }
      } finally {
        for (const target of begun.reverse()) {
          try {
            await destination.finishStream?.(resolved.destinationConfig, target.destination, ctx);
          } catch (error) {
            if (!failedError) {
              failedError = error;
              failedStream = target.label;
              streamAbort.abort();
            }
          }
        }
      }
    };

    // A CDC read consumes one logical replication slot per connection, so its streams
    // are read together. Other sources keep per-stream concurrency.
    if (source.spec.capabilities.cdc) {
      await runTargets(targets);
    } else {
      await mapLimit(targets, streamConcurrency, (target) => runTargets([target]));
    }
    if (failedError) throw failedError;
    if (signal.aborted) throw new CancelledError();

    const postLoadSupported = supportsPostLoad(bundle.destination.connector);
    let transformations: TransformRunSummary | undefined;
    if (!postLoadSupported) {
      send("WARN", unsupportedPostLoadMessage("transforms", bundle.destination.connector));
    } else {
      try {
        transformations = await runTransforms(
          { db: deps.db },
          {
            workspaceId: job.workspace_id,
            connectionId: bundle.connection.id,
            jobId: job.id,
            trigger: "sync",
            destinationConnector: bundle.destination.connector,
            destinationConfig: resolved.destinationConfig,
            ...(partialStreamRun
              ? {
                  streamScope: {
                    allStreams: allSelected.map((row) => ({
                      namespace: row.namespace,
                      stream: row.stream,
                    })),
                    freshStreams: selected.map((row) => ({
                      namespace: row.namespace,
                      stream: row.stream,
                    })),
                  },
                }
              : {}),
            signal,
            log: send,
          },
        );
        if (transformations.run) {
          send(
            transformations.run.status === "succeeded" ? "INFO" : "WARN",
            `transforms ${transformations.run.status}: ${transformations.succeeded} succeeded, ${transformations.failed} failed, ${transformations.skipped} skipped`,
          );
        }
      } catch (error) {
        if (isCancelled(error)) throw error;
        // Transform failures are reported separately and never fail the data load.
        send("WARN", `transform execution failed: ${publicError(error)}`);
      }
    }

    if (signal.aborted) throw new CancelledError();

    let quality: QualityRunSummary | undefined;
    if (!postLoadSupported) {
      send("WARN", unsupportedPostLoadMessage("quality checks", bundle.destination.connector));
    } else {
      try {
        quality = await runQualityChecks(
          { db: deps.db, log: send },
          {
            workspaceId: job.workspace_id,
            connectionId: bundle.connection.id,
            jobId: job.id,
            destinationConnector: bundle.destination.connector,
            destinationConfig: resolved.destinationConfig,
            streams: selected.map((row) => ({
              namespace: row.namespace,
              stream: row.stream,
              columnRenames: row.column_renames ?? {},
            })),
            signal,
          },
        );
        if (quality.checks > 0) {
          send(
            quality.failed > 0 || quality.errors > 0 ? "WARN" : "INFO",
            `quality checks: ${quality.passed} passed, ${quality.failed} failed, ${quality.errors} errors`,
          );
        }
      } catch (error) {
        if (isCancelled(error)) throw error;
        send("WARN", `quality checks failed to run: ${publicError(error)}`);
      }
    }

    if (signal.aborted) throw new CancelledError();

    send(
      "INFO",
      `sync finished: ${records} records, ${bytes} bytes, ${streamCount} streams in ${Math.round((Date.now() - started) / 1000)}s`,
    );
    return { status: "succeeded", records, bytes, batches, transformations, quality };
  } catch (error) {
    const classified = classifyError(error);
    if (isCancelled(error)) {
      send("WARN", "sync cancelled");
      return { status: "cancelled", records, bytes, batches, errorClass: "cancelled", message: "cancelled" };
    }
    send(
      "ERROR",
      `attempt failed (${classified.errorClass}${failedStream ? `, stream ${failedStream}` : ""}): ${publicError(error)}`,
    );
    return {
      status: "failed",
      records,
      bytes,
      batches,
      errorClass: classified.errorClass,
      retryable: classified.retryable,
      message: publicError(error),
    };
  }
}
