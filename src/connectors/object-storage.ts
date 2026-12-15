import { randomUUID } from "node:crypto";
import { gzipSync } from "node:zlib";
import type {
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  DestinationConnector,
  JsonObject,
  JsonValue,
  RecordMessage,
} from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";
import { pickFields } from "../core/json.ts";
import { safeTableName } from "../core/catalog.ts";

export interface ObjectStorageConfig {
  bucket: string;
  prefix: string;
  compression: "none" | "gzip";
}

export interface ObjectStore {
  check(): Promise<void>;
  put(key: string, body: Buffer, contentType: string, contentEncoding?: string): Promise<void>;
  deletePrefix(prefix: string): Promise<void>;
  close?(): void;
}

export interface ObjectStorageDestinationOptions<C extends ObjectStorageConfig> {
  spec: ConnectorSpec;
  parseConfig: (config: JsonObject) => C;
  createStore: (config: C, ctx?: ConnectorContext) => ObjectStore;
}

interface RunState {
  store: ObjectStore;
  prefix: string;
  runId: string;
  sequence: number;
  compression: "none" | "gzip";
}

export function normalizePrefix(prefix: string): string {
  return prefix.trim().replace(/^\/+|\/+$/g, "");
}

export function streamPrefix(config: ObjectStorageConfig, stream: ConfiguredStream): string {
  const parts = [normalizePrefix(config.prefix), safeTableName(stream.namespace), safeTableName(stream.name)].filter(
    Boolean,
  );
  return `${parts.join("/")}/`;
}

export function serializeRecords(stream: ConfiguredStream, records: RecordMessage[]): string {
  if (records.length === 0) return "";
  return `${records
    .map((record) => {
      const data = stream.selectedFields ? pickFields(record.data, stream.selectedFields) : record.data;
      const row: Record<string, JsonValue> = {
        ...data,
        _extracted_at: record.emittedAt,
        _deleted: record.meta?.deleted === true,
      };
      if (record.meta) row._meta = record.meta as JsonValue;
      return JSON.stringify(row);
    })
    .join("\n")}\n`;
}

function streamKey(stream: ConfiguredStream): string {
  return `${stream.namespace}\u0000${stream.name}`;
}

export function createObjectStorageDestination<C extends ObjectStorageConfig>(
  options: ObjectStorageDestinationOptions<C>,
): DestinationConnector {
  const runs = new WeakMap<ConnectorContext, Map<string, RunState>>();

  const parse = (config: JsonObject): C => options.parseConfig(config);

  return {
    spec: options.spec,

    async check(config: JsonObject): Promise<CheckResult> {
      const parsed = parse(config);
      const store = options.createStore(parsed);
      try {
        await store.check();
        return { status: "SUCCEEDED", message: `bucket ${parsed.bucket} is reachable` };
      } finally {
        store.close?.();
      }
    },

    async beginStream(
      config: JsonObject,
      stream: ConfiguredStream,
      ctx: ConnectorContext,
      beginOptions: { reset?: boolean } = {},
    ): Promise<void> {
      if (stream.syncMode.write.includes("deduped")) {
        throw new ConnectorError(
          "config",
          `stream ${stream.name}: object storage destinations support append and overwrite writes only`,
        );
      }
      const parsed = parse(config);
      let byStream = runs.get(ctx);
      const key = streamKey(stream);
      const existing = byStream?.get(key);
      if (existing && beginOptions.reset === false) return;
      const store = options.createStore(parsed, ctx);
      const prefix = streamPrefix(parsed, stream);
      if (stream.syncMode.write === "overwrite" && beginOptions.reset !== false) {
        try {
          await store.deletePrefix(prefix);
        } catch (error) {
          store.close?.();
          throw error;
        }
      }
      if (!byStream) {
        byStream = new Map();
        runs.set(ctx, byStream);
      }
      existing?.store.close?.();
      byStream.set(key, {
        store,
        prefix,
        runId: randomUUID(),
        sequence: 0,
        compression: parsed.compression,
      });
    },

    resolveTarget(config: JsonObject, stream: ConfiguredStream): string {
      return streamPrefix(parse(config), stream);
    },

    async writeBatch(
      _config: JsonObject,
      stream: ConfiguredStream,
      records: RecordMessage[],
      ctx: ConnectorContext,
    ): Promise<void> {
      if (records.length === 0) return;
      const run = runs.get(ctx)?.get(streamKey(stream));
      if (!run) {
        throw new ConnectorError(
          "platform",
          `object storage stream ${stream.namespace}.${stream.name} was not initialized`,
        );
      }
      const text = serializeRecords(stream, records);
      const body = run.compression === "gzip" ? gzipSync(Buffer.from(text)) : Buffer.from(text);
      const extension = run.compression === "gzip" ? ".jsonl.gz" : ".jsonl";
      const key = `${run.prefix}${run.runId}/${String(run.sequence).padStart(8, "0")}${extension}`;
      await run.store.put(
        key,
        body,
        run.compression === "gzip" ? "application/gzip" : "application/x-ndjson",
        run.compression === "gzip" ? "gzip" : undefined,
      );
      run.sequence += 1;
    },

    async finishStream(_config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> {
      const byStream = runs.get(ctx);
      const run = byStream?.get(streamKey(stream));
      if (!run) return;
      byStream!.delete(streamKey(stream));
      run.store.close?.();
    },

    async clearStream(config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void> {
      const parsed = parse(config);
      const store = options.createStore(parsed, ctx);
      try {
        await store.deletePrefix(streamPrefix(parsed, stream));
      } finally {
        store.close?.();
      }
    },
  };
}
