import type {
  ConfiguredStream,
  ConnectorContext,
  JsonObject,
  JsonValue,
  RecordMessage,
  SourceConnector,
} from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";
import { renameRecordData, validateConfiguredStream } from "../core/catalog.ts";
import { hashRecordFields, type SecretLookup } from "../core/crypto.ts";
import {
  previewTransformRecord,
  type TransformFetch,
  type TransformRuntime,
} from "./payload-transforms.ts";

export const PREVIEW_SAMPLE_BATCH_SIZE = 25;

export interface TransformPreviewResult {
  skipped: boolean;
  sourceRecord: JsonObject;
  requestPayload: JsonObject | JsonObject[] | null;
  response: JsonValue | null;
  destinationRecord: JsonObject;
  statusCode: number | null;
  durationMs: number;
}

export interface TransformPreviewInput {
  sourceConnector: SourceConnector;
  sourceConfig: JsonObject;
  stream: ConfiguredStream;
  runtime: TransformRuntime;
  lookup: SecretLookup;
  /** Source-named fields to hash after transformation, matching the sync engine order. */
  hashedFields?: string[];
  piiSalt: string;
  signal: AbortSignal;
  fetchImpl?: TransformFetch;
}

/**
 * Fetch one random record from the first non-empty source batch read with full-refresh mode.
 * The preview never persists state and never touches the destination.
 */
export async function sampleSourceRecord(
  sourceConnector: SourceConnector,
  sourceConfig: JsonObject,
  stream: ConfiguredStream,
  signal: AbortSignal,
): Promise<RecordMessage> {
  const readModes = sourceConnector.spec.capabilities.readModes ?? [];
  if (!readModes.includes("full_refresh")) {
    throw new ConnectorError(
      "config",
      `transformation preview requires a source that supports full_refresh reads (${sourceConnector.spec.name} supports: ${readModes.join(", ") || "none"})`,
    );
  }
  const previewStream: ConfiguredStream = {
    ...stream,
    syncMode: { ...stream.syncMode, read: "full_refresh" },
  };
  validateConfiguredStream(previewStream);
  const ctx: ConnectorContext = {
    signal,
    logger: () => undefined,
    batchSize: PREVIEW_SAMPLE_BATCH_SIZE,
  };
  for await (const batch of sourceConnector.read(sourceConfig, [previewStream], new Map(), ctx)) {
    const candidates = batch.records.filter((record) => record.meta?.deleted !== true);
    if (candidates.length === 0) continue;
    const index = Math.floor(Math.random() * candidates.length);
    return candidates[index]!;
  }
  throw new ConnectorError(
    "config",
    `source stream ${stream.namespace}.${stream.name} returned no records to preview`,
  );
}

export async function previewStreamTransformation(
  input: TransformPreviewInput,
): Promise<TransformPreviewResult> {
  const sourceRecord = await sampleSourceRecord(
    input.sourceConnector,
    input.sourceConfig,
    input.stream,
    input.signal,
  );
  const renamed = renameRecordData(sourceRecord.data, input.stream.columnRenames);
  const preview = await previewTransformRecord(input.runtime, { ...renamed }, {
    signal: input.signal,
    lookup: input.lookup,
    ...(input.fetchImpl ? { fetchImpl: input.fetchImpl } : {}),
  });
  const destinationRecord: JsonObject = { ...preview.data };
  const destinationHashedFields = (input.hashedFields ?? []).map(
    (field) => input.stream.columnRenames?.[field] ?? field,
  );
  if (destinationHashedFields.length > 0) {
    hashRecordFields(destinationRecord, destinationHashedFields, input.piiSalt);
  }
  return {
    skipped: preview.skipped,
    sourceRecord: sourceRecord.data,
    requestPayload: preview.payload,
    response: preview.response,
    destinationRecord,
    statusCode: preview.statusCode,
    durationMs: preview.durationMs,
  };
}
