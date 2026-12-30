const TOKEN_KEY = "gasbyte.token";

export interface AuthConfig {
  mode: "token" | "proxy" | "none";
  token_required: boolean;
  token_accepted: boolean;
  identity_header: string | null;
  sign_out_url: string | null;
}

export interface Identity {
  actor: string;
  role: "viewer" | "editor" | "admin" | null;
  mode: "token" | "proxy" | "none";
}

export interface AuditRow {
  id: number;
  workspace_id: string | null;
  actor: string;
  role: string | null;
  auth_mode: string | null;
  action: string;
  object_type: string | null;
  object_id: string | null;
  detail: unknown;
  method: string | null;
  path: string | null;
  status: number | null;
  request_id: string | null;
  duration_ms: number | null;
  ts: string;
}

export interface AuditPage {
  audit: AuditRow[];
  has_more: boolean;
  next_offset: number;
}

export interface AuditFilterOptions {
  actors: string[];
  actions: string[];
}

export class Unauthorized extends Error {
  constructor() {
    super("unauthorized");
  }
}

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) ?? "";
}

export function setToken(token: string): void {
  if (token) localStorage.setItem(TOKEN_KEY, token);
  else localStorage.removeItem(TOKEN_KEY);
}

const unauthorizedListeners = new Set<() => void>();

export function onUnauthorized(listener: () => void): () => void {
  unauthorizedListeners.add(listener);
  return () => {
    unauthorizedListeners.delete(listener);
  };
}

function handleUnauthorized(): Unauthorized {
  setToken("");
  for (const listener of unauthorizedListeners) listener();
  return new Unauthorized();
}

function errorFromText(text: string, status: number): Error {
  let message = text || `HTTP ${status}`;
  try {
    const parsed = JSON.parse(text) as { error?: string };
    if (parsed.error) message = parsed.error;
  } catch {
    // keep raw
  }
  return new Error(message);
}

export async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getToken();
  const response = await fetch(`/api${path}`, {
    ...init,
    headers: {
      accept: "application/json",
      ...(init.body === undefined ? {} : { "content-type": "application/json" }),
      ...(token ? { authorization: `Bearer ${token}` } : {}),
      ...init.headers,
    },
  });
  if (response.status === 401) throw handleUnauthorized();
  const text = await response.text();
  if (!response.ok) throw errorFromText(text, response.status);
  return (text ? JSON.parse(text) : undefined) as T;
}

export async function streamJobEvents(
  jobId: string,
  options: { after?: number; signal?: AbortSignal; onEvent: (event: JobStreamEvent) => void },
): Promise<void> {
  const token = getToken();
  const after = options.after ?? 0;
  const response = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/events?after=${after}`, {
    method: "GET",
    headers: {
      accept: "text/event-stream",
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    signal: options.signal,
  });
  if (response.status === 401) throw handleUnauthorized();
  if (!response.ok) throw errorFromText(await response.text(), response.status);
  const body = response.body;
  if (!body) return;
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  const dispatch = (frame: string): void => {
    const dataLines: string[] = [];
    for (const line of frame.split(/\r?\n/)) {
      if (!line || line.startsWith(":")) continue;
      const colon = line.indexOf(":");
      const field = colon === -1 ? line : line.slice(0, colon);
      if (field !== "data") continue;
      let value = colon === -1 ? "" : line.slice(colon + 1);
      if (value.startsWith(" ")) value = value.slice(1);
      dataLines.push(value);
    }
    if (dataLines.length === 0) return;
    let event: JobStreamEvent;
    try {
      event = JSON.parse(dataLines.join("\n")) as JobStreamEvent;
    } catch {
      return;
    }
    options.onEvent(event);
  };
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      for (;;) {
        const match = /\r?\n\r?\n/.exec(buffer);
        if (!match) break;
        const frame = buffer.slice(0, match.index);
        buffer = buffer.slice(match.index + match[0].length);
        dispatch(frame);
      }
    }
    buffer += decoder.decode();
    if (buffer.trim()) dispatch(buffer);
  } finally {
    reader.releaseLock();
  }
}

export interface ConfigSchema {
  type?: string | string[];
  format?: string;
  title?: string;
  description?: string;
  default?: unknown;
  enum?: unknown[];
  properties?: Record<string, ConfigSchema>;
  items?: ConfigSchema;
  required?: string[];
}

export interface ConnectorSpec {
  name: string;
  actorType: "source" | "destination";
  version: string;
  description?: string;
  supportLevel?: "certified" | "community" | "custom";
  connectionSpecification: ConfigSchema;
  capabilities: { readModes?: string[]; writeModes?: string[] };
}

export type SecretKind = "string" | "number" | "json";

export interface SecretInfo {
  key: string;
  name: string;
  kind: SecretKind;
  description: string;
  updated_by: string;
  updated_at: string;
}

export interface SecretList {
  secrets: SecretInfo[];
}

export interface SourceRow {
  id: string;
  name: string;
  connector: string;
  config: Record<string, unknown>;
  last_checked_at: string | null;
  last_check_ok: boolean | null;
  last_check_message: string | null;
  created_at: string;
  created_by: string | null;
}

export interface DestinationRow extends SourceRow {}

export interface ConnectorOption {
  value: string;
  label: string;
  description?: string;
  workspaceId?: string;
}

export interface StreamSchema {
  name: string;
  namespace: string;
  jsonSchema: { title?: string; properties?: Record<string, { type?: string; format?: string }> };
  primaryKey: string[][];
  cursorFields: string[];
  supportedReadModes: string[];
}

export interface Catalog {
  streams: StreamSchema[];
}

export interface ConnectionSummary {
  id: string;
  name: string;
  source_id: string;
  destination_id: string;
  source_name: string;
  destination_name: string;
  stream_count: number;
  status: "active" | "paused";
  last_run_at: string | null;
  schedule: Schedule;
  next_run_at: string | null;
}

export interface StreamConfig {
  namespace: string;
  stream: string;
  read_mode: string;
  write_mode: string;
  cursor_field: string | null;
  primary_keys: string[];
}

export interface Job {
  id: string;
  connection_name?: string;
  kind: "sync" | "transform";
  transform_targets?: string[] | null;
  status: "pending" | "claimed" | "running" | "succeeded" | "failed" | "cancelled";
  attempts: number;
  trigger: "manual" | "schedule" | "retry";
  schedule_type?: "manual" | "interval" | "cron" | null;
  progress_done?: number | null;
  progress_total?: number | null;
  attempt_number?: number | null;
  attempt_status?: "running" | "succeeded" | "failed" | "cancelled" | null;
  attempt_started_at?: string | null;
  error_class?: string | null;
  error_message?: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
}

export interface JobAttempt {
  n: number;
  status: "running" | "succeeded" | "failed" | "cancelled";
  started_at: string;
  finished_at: string | null;
  records: number;
  bytes: number;
  error_class: string | null;
  error_message: string | null;
}

export type JobStreamEvent =
  | { type: "log"; id: number; job_id?: string; attempt: number; ts: string; level: string; message: string }
  | { type: "job"; job: Job; attempts: JobAttempt[] }
  | { type: "end"; status: Job["status"] };

export interface JobDetail {
  job: Job;
  attempts?: JobAttempt[];
}

export interface JobPage {
  jobs: Job[];
  total: number;
}

export type JobStatsRange = "1h" | "6h" | "24h" | "7d" | "30d";

export interface JobStatsBucket {
  start: string;
  succeeded: number;
  failed: number;
  cancelled: number;
  active: number;
}

export interface JobStats {
  range: JobStatsRange;
  since: string;
  until: string;
  totals: { total: number; succeeded: number; failed: number; cancelled: number; active: number };
  buckets: JobStatsBucket[];
}

export interface LogLine {
  id: number;
  ts: string;
  level: string;
  message: string;
}

export type Schedule =
  | { type: "manual" }
  | { type: "interval"; minutes: number }
  | { type: "cron"; expression: string; timezone: string };

export interface ConnectionDetailRow extends ConnectionSummary {
  schedule: Schedule;
  schema_policy: "propagate_fields" | "propagate_all" | "manual" | "pause";
  auto_backfill: boolean;
  next_run_at: string | null;
  last_schema_check_at: string | null;
  discovered_catalog: Catalog | null;
  pending_catalog: unknown | null;
}

export interface StreamConfigRow {
  namespace: string;
  stream: string;
  selected: boolean;
  read_mode: "full_refresh" | "incremental" | "cdc";
  hashed_fields: string[];
  delete_mode: "soft" | "hard" | "ignore";
  write_mode: "append" | "overwrite" | "append_deduped" | "overwrite_deduped";
  cursor_field: string | null;
  primary_keys: string[];
  selected_fields: string[] | null;
  column_renames: Record<string, string>;
  schema: { properties?: Record<string, { type?: string | string[]; format?: string }> };
  is_resumable: boolean;
  transformation?: StreamTransformationBinding | null;
}

export interface QualityCheckRow {
  id: string;
  namespace: string;
  stream: string;
  name: string;
  kind: "row_count" | "freshness" | "null_fraction" | "duplicate_count";
  column_name: string | null;
  config: Record<string, unknown>;
  enabled: boolean;
  last_status: "passed" | "failed" | "error" | null;
  last_observed: number | null;
  last_message: string | null;
  last_checked_at: string | null;
  last_good_at: string | null;
}

export interface TransformModelRow {
  id: string;
  connection_id: string;
  name: string;
  sql: string;
  depends_on: string[];
  enabled: boolean;
  schedule: Schedule;
  run_after_sync: boolean;
  next_run_at: string | null;
  created_at?: string;
  updated_at?: string;
}

export interface TransformRunRow {
  id: string;
  job_id: string | null;
  trigger: "sync" | "manual" | "schedule";
  status: "succeeded" | "partial" | "failed";
  results: Array<{ name: string; status: string; duration_ms: number; error?: string }>;
  error_message: string | null;
  started_at: string;
  duration_ms: number;
}

export interface UsageReport {
  window_days: number;
  rate_per_gb: number | null;
  connections: Array<{
    id: string;
    name: string;
    jobs: number;
    succeeded: number;
    failed: number;
    active: number;
    records: number;
    bytes: number;
    runtime_seconds: number;
    estimated_cost: number | null;
  }>;
  totals: { jobs: number; records: number; bytes: number; runtime_seconds: number; estimated_cost: number };
}

export type PayloadTransformMode = "row" | "row_parallel" | "batch";
export type PayloadTransformFormat = "auto" | "object" | "array";
export type PayloadTransformResponseFormat = "same" | "object" | "array";
export type PayloadTransformAttributeType =
  | "any"
  | "string"
  | "number"
  | "boolean"
  | "object"
  | "array";

export type PayloadTransformKind = "http" | "inline_ts";

export interface PayloadTransform {
  id: string;
  workspace_id: string;
  name: string;
  description: string | null;
  kind: PayloadTransformKind;
  url: string;
  headers: Record<string, string>;
  script_source: string | null;
  attributes: string[];
  attribute_types: Record<string, PayloadTransformAttributeType>;
  payload_format: PayloadTransformFormat;
  timeout_ms: number;
  max_attempts: number;
  max_concurrency: number;
  rate_limit_per_minute: number | null;
  idempotency_header: string;
  allow_private_network: boolean;
  enabled: boolean;
  created_by: string | null;
  created_at: string;
  updated_at: string;
  used_by?: number;
}

export interface TransformRowAttributeValue {
  source: "row";
}
export interface TransformBatchAttributeValue {
  source: "batch";
}
export interface TransformColumnAttributeValue {
  source: "column";
  column: string;
}
export interface TransformStaticAttributeValue {
  source: "static";
  value: unknown;
}
export type TransformAttributeValue =
  | TransformRowAttributeValue
  | TransformBatchAttributeValue
  | TransformColumnAttributeValue
  | TransformStaticAttributeValue;

export interface StreamTransformationBinding {
  transformId: string;
  mode: PayloadTransformMode;
  payloadFormat?: "object" | "array" | null;
  responseFormat?: PayloadTransformResponseFormat;
  responseAttribute?: string | null;
  attributeValues: Record<string, TransformAttributeValue>;
  batchSize: number;
  maxBytes: number;
  concurrency: number;
}

export interface TransformationDiagnostics {
  failure_kind:
    | "http"
    | "timeout"
    | "network"
    | "invalid_response"
    | "invalid_shape"
    | "blocked"
    | "script";
  endpoint: string;
  request_body: string | null;
  request_body_truncated: boolean;
  status_code: number | null;
  status_text: string | null;
  content_type: string | null;
  response_body: string | null;
  response_body_truncated: boolean;
  request_id: string | null;
  retry_after: string | null;
  retryable: boolean;
  attempts: number;
  duration_ms: number;
  cause: string | null;
}

export interface TransformationPreviewResult {
  ok: boolean;
  skipped?: boolean;
  source_record?: Record<string, unknown>;
  request_payload?: unknown;
  response?: unknown;
  destination_record?: Record<string, unknown>;
  status_code?: number | null;
  duration_ms?: number;
  error?: string;
  diagnostics?: TransformationDiagnostics;
}

export interface TransformTestResult {
  ok: boolean;
  status_code: number | null;
  duration_ms: number;
  response?: unknown;
  error?: string;
  diagnostics?: TransformationDiagnostics;
}

export interface TransformExecution {
  id: string;
  workspace_id: string;
  connection_id: string;
  connection_name?: string;
  job_id: string | null;
  transform_id: string | null;
  transform_name: string;
  namespace: string;
  stream: string;
  mode: PayloadTransformMode;
  status: "succeeded" | "failed" | "cancelled";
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
  diagnostics: TransformationDiagnostics | null;
  created_at: string;
}

export interface TriggerSummary {
  id: string;
  workspace_id: string;
  name: string;
  description: string | null;
  kind: "http" | "chat" | "incident" | "object_storage";
  url: string;
  events: string[];
  config: Record<string, unknown>;
  payload_format: "cloudevents" | "legacy_alert";
  secret_name: string | null;
  timeout_ms: number;
  max_attempts: number;
  allow_private_network: boolean;
  enabled: boolean;
  disabled_reason: string | null;
  created_at: string;
  updated_at: string;
  used_by: number;
  pending_deliveries: number;
  dead_deliveries: number;
  last_delivery_at: string | null;
}

export interface TriggerBinding {
  trigger_id: string;
  events: string[];
  filters?: Record<string, unknown>;
  payload?: {
    message_key?: string;
    templates?: Record<string, unknown>;
    template?: unknown;
    vars?: Record<string, unknown>;
  };
  enabled: boolean;
}

export interface TriggerUsage {
  connection_id: string;
  connection_name: string;
  events: string[];
  enabled: boolean;
}

export interface InboundTrigger {
  id: string;
  workspace_id: string;
  connection_id: string;
  name: string;
  enabled: boolean;
  rate_limit_per_minute: number;
  last_used_at: string | null;
  created_at: string;
  updated_at: string;
  connection_name?: string;
}

export interface EventTypeInfo {
  type: string;
  description: string;
  legacy?: string;
}

export interface TriggerDelivery {
  id: string;
  trigger_id: string;
  event_id: string;
  status: "pending" | "delivering" | "delivered" | "failed" | "dead";
  attempts: number;
  next_attempt_at: string;
  last_status_code: number | null;
  last_error: string | null;
  duration_ms: number | null;
  created_at: string;
  finished_at: string | null;
}

export interface TriggerTestResult {
  ok: boolean;
  status_code: number | null;
  duration_ms: number;
  error: string | null;
}

export interface ConnectionBundle {
  connection: ConnectionDetailRow;
  source: SourceRow;
  destination: DestinationRow;
  streams: StreamConfigRow[];
}

export interface SchemaChange {
  kind: string;
  stream: string;
  field?: string;
  breaking: boolean;
}

export interface SchemaEvaluation {
  status: "clean" | "applied" | "pending" | "paused";
  diff: { changes: SchemaChange[]; breaking: boolean };
  catalog: Catalog;
  schemaHash?: string;
}

export interface CertifyCheck {
  name: string;
  ok: boolean;
  detail: string;
}

export interface CertifyResult {
  name: string;
  ok: boolean;
  checks: CertifyCheck[];
}
