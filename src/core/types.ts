export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };

export interface JsonSchema {
  type?: string | string[];
  format?: string;
  title?: string;
  description?: string;
  properties?: Record<string, JsonSchema>;
  required?: string[];
  items?: JsonSchema;
  enum?: JsonValue[];
  additionalProperties?: boolean | JsonSchema;
  [key: string]: unknown;
}

export type ReadMode = "full_refresh" | "incremental" | "cdc";
export type DeleteMode = "soft" | "hard" | "ignore";
export type WriteMode = "append" | "overwrite" | "append_deduped" | "overwrite_deduped";

export interface SyncMode {
  read: ReadMode;
  write: WriteMode;
}

export interface StreamSchema {
  /** Stream name, e.g. a table name. */
  name: string;
  /** Destination-side namespace, e.g. a schema. */
  namespace: string;
  jsonSchema: JsonSchema;
  /** Each entry is one primary-key column set. Composite keys are a single entry. */
  primaryKey: string[][];
  /** Candidate cursor fields advertised by the source. */
  cursorFields: string[];
  supportedReadModes: ReadMode[];
  isResumable: boolean;
}

export interface Catalog {
  streams: StreamSchema[];
}

/** A stream selection bound to a connection. */
export interface ConfiguredStream {
  name: string;
  namespace: string;
  jsonSchema: JsonSchema;
  primaryKey: string[][];
  cursor: string | null;
  selectedFields: string[] | null;
  /** Source column name -> destination column name. Unlisted columns keep their name. */
  columnRenames?: Record<string, string>;
  isResumable: boolean;
  hashedFields?: string[];
  deleteMode?: DeleteMode;
  syncMode: SyncMode;
}

export interface RecordMessage {
  stream: string;
  namespace: string;
  data: JsonObject;
  emittedAt: string;
  meta?: Record<string, JsonValue>;
}

export interface StreamState {
  version: number;
  data: JsonValue;
}

/** One atomic unit of source output: records plus the state that covers exactly them. */
export interface ReadBatch {
  records: RecordMessage[];
  state: StreamState | null;
  /** Present when a read covers multiple streams; identifies the batch's target stream. */
  stream?: { namespace: string; name: string };
  /** Present when the source detected an additive schema change. */
  schema?: JsonSchema;
  /** Present for change-data-capture batches. */
  stats?: { slot: string; lsn: string; lagSeconds: number };
}

export interface CheckResult {
  status: "SUCCEEDED" | "FAILED";
  message: string;
}

export interface ConnectorSpec {
  name: string;
  actorType: "source" | "destination";
  version: string;
  protocolVersion: string;
  description?: string;
  supportLevel?: "certified" | "community" | "custom";
  documentationUrl?: string;
  connectionSpecification: JsonSchema;
  capabilities: {
    readModes?: ReadMode[];
    writeModes?: WriteMode[];
    cdc?: boolean;
    transport?: Array<"stdio" | "socket">;
  };
}

export interface ConnectorContext {
  signal: AbortSignal;
  logger: (level: "DEBUG" | "INFO" | "WARN" | "ERROR", message: string, extra?: JsonObject) => void;
  /** Global override; when unset, connectors use their configured batch_size. */
  batchSize?: number;
  /** Called after the engine durably persists batch state. */
  onStateCommitted?: (state: StreamState) => void | Promise<void>;
}

/**
 * MySQL accounts can enforce a much lower connection cap than the global
 * server limit. A connector reports how many connections it needs so the
 * engine can size stream concurrency before opening any of them.
 */
export interface ConnectionBudget {
  /** Identity of the server account the limit applies to (host:port/user). */
  account: string;
  /** Maximum simultaneous connections for this account during a sync. */
  maxConnections?: number;
  /** Connections held for the whole sync regardless of stream count. */
  fixedConnections?: number;
  /** Additional connections held per active stream. */
  perStream: number;
  /** Extra connection used transiently for DDL or schema work. */
  transientConnections?: number;
}

export interface ConnectorOption {
  value: string;
  label: string;
  description?: string;
  /** Owning container identifier when options are grouped by a parent resource. */
  workspaceId?: string;
}

export interface SourceConnector {
  spec: ConnectorSpec;
  check(config: JsonObject): Promise<CheckResult>;
  discover(config: JsonObject): Promise<Catalog>;
  /** Fetch selectable values for a configuration field using the connector's API. */
  listOptions?(config: JsonObject, field: string): Promise<ConnectorOption[]>;
  /** Account connection budget used to cap sync stream concurrency. */
  connectionBudget?(config: JsonObject): ConnectionBudget | undefined;
  /** Best-effort count of records the next read will emit; null when unknown. */
  countRecords?(
    config: JsonObject,
    stream: ConfiguredStream,
    state: StreamState | undefined,
    ctx: ConnectorContext,
  ): Promise<number | null>;
  read(
    config: JsonObject,
    streams: ConfiguredStream[],
    states: Map<string, StreamState>,
    ctx: ConnectorContext,
  ): AsyncIterable<ReadBatch>;
}

export interface DestinationConnector {
  spec: ConnectorSpec;
  check(config: JsonObject): Promise<CheckResult>;
  /** Account connection budget used to cap sync stream concurrency. */
  connectionBudget?(config: JsonObject): ConnectionBudget | undefined;
  /**
   * Called once per stream before the first batch. Handles DDL and, when
   * `options.reset` is true (the default), overwrite truncation. Schema
   * evolution calls with `reset: false` so existing data is preserved.
   */
  beginStream(
    config: JsonObject,
    stream: ConfiguredStream,
    ctx: ConnectorContext,
    options?: { reset?: boolean },
  ): Promise<void>;
  /**
   * Stable destination identity for a stream (for example schema.table or a
   * prefix). Used to reject two selected streams that would overwrite the same
   * destination target before any truncation or writes.
   */
  resolveTarget?(config: JsonObject, stream: ConfiguredStream): string;
  /** Must durably commit all records before resolving. */
  writeBatch(
    config: JsonObject,
    stream: ConfiguredStream,
    records: RecordMessage[],
    ctx: ConnectorContext,
  ): Promise<void>;
  finishStream?(config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void>;
  /** Truncate the destination stream and its raw/history tables. */
  clearStream?(config: JsonObject, stream: ConfiguredStream, ctx: ConnectorContext): Promise<void>;
}

export type Connector = SourceConnector | DestinationConnector;

export function isSource(c: Connector): c is SourceConnector {
  return c.spec.actorType === "source";
}

export function streamKey(namespace: string, name: string): string {
  return `${namespace}.${name}`;
}

export interface SyncMetrics {
  records: number;
  batches: number;
  streams: number;
  bytes: number;
  startedAt: string;
  finishedAt?: string;
}
