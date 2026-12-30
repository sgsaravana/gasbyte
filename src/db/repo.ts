import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type { Queryable } from "./event-repo.ts";
import type { Catalog, DeleteMode, JsonObject, JsonSchema, ReadMode, StreamState } from "../core/types.ts";
import type { EncryptedValue } from "../core/crypto.ts";
import { ConnectorError } from "../core/errors.ts";
import { stateBlobKey } from "../runtime/blob-store.ts";
import { NOTIFY_CHANNELS, notify } from "./notify.ts";

export interface WorkspaceRow {
  id: string;
  name: string;
  created_at: Date;
}

export interface SourceRow {
  id: string;
  workspace_id: string;
  connector: string;
  name: string;
  config: JsonObject;
  last_checked_at: Date | null;
  last_check_ok: boolean | null;
  last_check_message: string | null;
  created_at: Date;
  created_by: string | null;
  updated_at: Date;
}

export interface EndpointCheckResult {
  ok: boolean;
  message: string;
}

export interface DestinationRow extends SourceRow {}

export interface ConnectionRow {
  id: string;
  workspace_id: string;
  source_id: string;
  destination_id: string;
  name: string;
  status: "active" | "paused";
  schedule: import("../core/schedule.ts").Schedule;
  schema_policy: "propagate_fields" | "propagate_all" | "manual" | "pause";
  auto_backfill: boolean;
  next_run_at: Date | null;
  last_schema_check_at: Date | null;
  pending_catalog: Catalog | null;
  pending_diff: unknown | null;
  discovered_catalog: Catalog | null;
  schema_hash: string | null;
  created_at: Date;
  updated_at: Date;
}

export interface StreamConfigRow {
  connection_id: string;
  namespace: string;
  stream: string;
  selected: boolean;
  read_mode: ReadMode;
  write_mode: "append" | "overwrite" | "append_deduped" | "overwrite_deduped";
  cursor_field: string | null;
  primary_keys: string[];
  selected_fields: string[] | null;
  column_renames: Record<string, string>;
  schema: JsonSchema;
  is_resumable: boolean;
  hashed_fields: string[];
  delete_mode: DeleteMode;
  updated_at: Date;
}

export interface JobStream {
  namespace: string;
  stream: string;
}

export type JobTrigger = "manual" | "schedule" | "retry";
export type JobKind = "sync" | "transform";
export type TransformRunTrigger = "sync" | "manual" | "schedule";

export interface JobRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  kind: JobKind;
  trigger: JobTrigger;
  /** Target SQL transform model names for transform jobs; null for sync jobs. */
  transform_targets: string[] | null;
  status: "pending" | "claimed" | "running" | "succeeded" | "failed" | "cancelled";
  visible_at: Date;
  lease_expires_at: Date | null;
  lease_id: string | null;
  attempts: number;
  max_attempts: number;
  priority: number;
  timeout_seconds: number;
  cancel_requested: boolean;
  start_notified: boolean;
  error_class: string | null;
  error_message: string | null;
  streams: JobStream[] | null;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
}

/** Fencing token proving a worker still owns the attempt it is writing for. */
export interface LeaseFence {
  jobId: string;
  attempt: number;
  leaseId: string;
}

export interface AttemptRow {
  id: string;
  job_id: string;
  n: number;
  status: "running" | "succeeded" | "failed" | "cancelled";
  started_at: Date;
  finished_at: Date | null;
  records: number;
  /** Source records the attempt expects to read; null when the source cannot count them. */
  planned_records: number | null;
  bytes: number;
  error_class: string | null;
  error_message: string | null;
}

export interface JobLogRow {
  id: number;
  job_id: string;
  attempt: number;
  ts: Date;
  level: string;
  message: string;
}

export interface ConnectionBundle {
  connection: ConnectionRow;
  source: SourceRow;
  destination: DestinationRow;
  streams: StreamConfigRow[];
}

export interface ConnectionSummary extends ConnectionRow {
  source_name: string;
  source_connector: string;
  destination_name: string;
  destination_connector: string;
  stream_count: number;
  last_run_at: Date | null;
}

const DEFAULT_WORKSPACE = "default";

export async function ensureDefaultWorkspace(db: Db): Promise<WorkspaceRow> {
  const existing = await db.query<WorkspaceRow>("select * from workspaces where name = $1", [DEFAULT_WORKSPACE]);
  if (existing.rows[0]) return existing.rows[0];
  const inserted = await db.query<WorkspaceRow>(
    "insert into workspaces (id, name) values ($1, $2) on conflict (name) do update set name = excluded.name returning *",
    [randomUUID(), DEFAULT_WORKSPACE],
  );
  return inserted.rows[0]!;
}

export async function createSource(
  db: Db,
  workspaceId: string,
  input: { connector: string; name: string; config: JsonObject; createdBy?: string | null },
): Promise<SourceRow> {
  const row = await db.query<SourceRow>(
    `insert into sources (id, workspace_id, connector, name, config, created_by)
     values ($1, $2, $3, $4, $5, $6) returning *`,
    [randomUUID(), workspaceId, input.connector, input.name, input.config, input.createdBy ?? null],
  );
  return row.rows[0]!;
}

export async function updateSource(
  db: Db,
  workspaceId: string,
  id: string,
  input: { connector: string; name: string; config: JsonObject },
): Promise<SourceRow | null> {
  const row = await db.query<SourceRow>(
    `update sources
        set connector = $3, name = $4, config = $5, updated_at = now(),
            last_checked_at = null, last_check_ok = null, last_check_message = null
      where workspace_id = $1 and id = $2
      returning *`,
    [workspaceId, id, input.connector, input.name, input.config],
  );
  return row.rows[0] ?? null;
}

export async function setSourceCheck(
  db: Db,
  workspaceId: string,
  id: string,
  result: EndpointCheckResult | null,
): Promise<void> {
  await db.query(
    `update sources
        set last_checked_at = $3, last_check_ok = $4, last_check_message = $5
      where workspace_id = $1 and id = $2`,
    [workspaceId, id, result ? new Date() : null, result?.ok ?? null, result?.message ?? null],
  );
}

export async function listSources(db: Db, workspaceId: string): Promise<SourceRow[]> {
  return (await db.query<SourceRow>("select * from sources where workspace_id = $1 order by name", [workspaceId])).rows;
}

export async function getSource(db: Db, workspaceId: string, idOrName: string): Promise<SourceRow | null> {
  const byId = await db.query<SourceRow>("select * from sources where workspace_id = $1 and id::text = $2", [
    workspaceId,
    idOrName,
  ]);
  if (byId.rows[0]) return byId.rows[0];
  const byName = await db.query<SourceRow>("select * from sources where workspace_id = $1 and name = $2", [
    workspaceId,
    idOrName,
  ]);
  return byName.rows[0] ?? null;
}

export async function deleteSource(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from sources where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export async function createDestination(
  db: Db,
  workspaceId: string,
  input: { connector: string; name: string; config: JsonObject; createdBy?: string | null },
): Promise<DestinationRow> {
  const row = await db.query<DestinationRow>(
    `insert into destinations (id, workspace_id, connector, name, config, created_by)
     values ($1, $2, $3, $4, $5, $6) returning *`,
    [randomUUID(), workspaceId, input.connector, input.name, input.config, input.createdBy ?? null],
  );
  return row.rows[0]!;
}

export async function updateDestination(
  db: Db,
  workspaceId: string,
  id: string,
  input: { connector: string; name: string; config: JsonObject },
): Promise<DestinationRow | null> {
  const row = await db.query<DestinationRow>(
    `update destinations
        set connector = $3, name = $4, config = $5, updated_at = now(),
            last_checked_at = null, last_check_ok = null, last_check_message = null
      where workspace_id = $1 and id = $2
      returning *`,
    [workspaceId, id, input.connector, input.name, input.config],
  );
  return row.rows[0] ?? null;
}

export async function setDestinationCheck(
  db: Db,
  workspaceId: string,
  id: string,
  result: EndpointCheckResult | null,
): Promise<void> {
  await db.query(
    `update destinations
        set last_checked_at = $3, last_check_ok = $4, last_check_message = $5
      where workspace_id = $1 and id = $2`,
    [workspaceId, id, result ? new Date() : null, result?.ok ?? null, result?.message ?? null],
  );
}

export async function listDestinations(db: Db, workspaceId: string): Promise<DestinationRow[]> {
  return (
    await db.query<DestinationRow>("select * from destinations where workspace_id = $1 order by name", [workspaceId])
  ).rows;
}

export async function getDestination(
  db: Db,
  workspaceId: string,
  idOrName: string,
): Promise<DestinationRow | null> {
  const byId = await db.query<DestinationRow>("select * from destinations where workspace_id = $1 and id::text = $2", [
    workspaceId,
    idOrName,
  ]);
  if (byId.rows[0]) return byId.rows[0];
  const byName = await db.query<DestinationRow>("select * from destinations where workspace_id = $1 and name = $2", [
    workspaceId,
    idOrName,
  ]);
  return byName.rows[0] ?? null;
}

export async function deleteDestination(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from destinations where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export interface NewStreamConfig {
  namespace: string;
  stream: string;
  selected: boolean;
  readMode: ReadMode;
  writeMode: "append" | "overwrite" | "append_deduped" | "overwrite_deduped";
  cursorField: string | null;
  primaryKeys: string[];
  selectedFields: string[] | null;
  columnRenames?: Record<string, string>;
  schema: JsonSchema;
  isResumable: boolean;
  hashedFields?: string[];
  deleteMode?: DeleteMode;
}

export async function createConnection(
  db: Db,
  workspaceId: string,
  input: {
    name: string;
    sourceId: string;
    destinationId: string;
    catalog: Catalog;
    schemaHash: string;
    streams: NewStreamConfig[];
    schedule?: import("../core/schedule.ts").Schedule;
    schemaPolicy?: ConnectionRow["schema_policy"];
    autoBackfill?: boolean;
    nextRunAt?: Date | null;
    lastSchemaCheckAt?: Date | null;
  },
): Promise<ConnectionRow> {
  return db.transaction(async (client) => {
    const id = randomUUID();
    const connection = await client.query<ConnectionRow>(
      `insert into connections
         (id, workspace_id, source_id, destination_id, name, discovered_catalog, schema_hash,
          schedule, schema_policy, auto_backfill, next_run_at, last_schema_check_at)
       values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) returning *`,
      [
        id,
        workspaceId,
        input.sourceId,
        input.destinationId,
        input.name,
        input.catalog,
        input.schemaHash,
        input.schedule ?? { type: "manual" },
        input.schemaPolicy ?? "manual",
        input.autoBackfill ?? false,
        input.nextRunAt ?? null,
        input.lastSchemaCheckAt ?? new Date(),
      ],
    );
    for (const stream of input.streams) {
      await client.query(
        `insert into stream_configs
           (connection_id, namespace, stream, selected, read_mode, write_mode, cursor_field,
            primary_keys, selected_fields, column_renames, schema, is_resumable, hashed_fields, delete_mode)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
        [
          id,
          stream.namespace,
          stream.stream,
          stream.selected,
          stream.readMode,
          stream.writeMode,
          stream.cursorField,
          stream.primaryKeys,
          stream.selectedFields,
          stream.columnRenames ?? {},
          stream.schema,
          stream.isResumable,
          stream.hashedFields ?? [],
          stream.deleteMode ?? "soft",
        ],
      );
    }
    return connection.rows[0]!;
  });
}

export async function listConnections(db: Db, workspaceId: string): Promise<ConnectionSummary[]> {
  return (
    await db.query<ConnectionSummary>(
      `select c.*, s.name as source_name, s.connector as source_connector,
              d.name as destination_name, d.connector as destination_connector,
              (select count(*)::int from stream_configs sc where sc.connection_id = c.id) as stream_count,
              (select max(j.created_at) from jobs j where j.connection_id = c.id) as last_run_at
       from connections c
       join sources s on s.id = c.source_id
       join destinations d on d.id = c.destination_id
       where c.workspace_id = $1
       order by c.name`,
      [workspaceId],
    )
  ).rows;
}

export async function getConnection(db: Db, workspaceId: string, idOrName: string): Promise<ConnectionRow | null> {
  const byId = await db.query<ConnectionRow>(
    "select * from connections where workspace_id = $1 and id::text = $2",
    [workspaceId, idOrName],
  );
  if (byId.rows[0]) return byId.rows[0];
  const byName = await db.query<ConnectionRow>("select * from connections where workspace_id = $1 and name = $2", [
    workspaceId,
    idOrName,
  ]);
  return byName.rows[0] ?? null;
}

export async function getConnectionBundle(db: Db, workspaceId: string, idOrName: string): Promise<ConnectionBundle | null> {
  const connection = await getConnection(db, workspaceId, idOrName);
  if (!connection) return null;
  const [source, destination, streams] = await Promise.all([
    db.query<SourceRow>("select * from sources where id = $1", [connection.source_id]),
    db.query<DestinationRow>("select * from destinations where id = $1", [connection.destination_id]),
    db.query<StreamConfigRow>("select * from stream_configs where connection_id = $1 order by namespace, stream", [
      connection.id,
    ]),
  ]);
  if (!source.rows[0] || !destination.rows[0]) return null;
  return {
    connection,
    source: source.rows[0],
    destination: destination.rows[0],
    streams: streams.rows,
  };
}

export async function updateDiscoveredCatalog(
  db: Db,
  connectionId: string,
  catalog: Catalog,
  schemaHash: string,
): Promise<void> {
  await db.query(
    "update connections set discovered_catalog = $2, schema_hash = $3, updated_at = now() where id = $1",
    [connectionId, catalog, schemaHash],
  );
}

export async function deleteConnection(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from connections where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export interface BlobReader {
  get(uri: string): Promise<string>;
}

export interface BlobWriter {
  put(key: string, data: string): Promise<string>;
}

export const DEFAULT_STATE_BLOB_THRESHOLD = 64 * 1024;

export async function loadStates(
  db: Db,
  connectionId: string,
  blobs?: BlobReader,
): Promise<Map<string, StreamState>> {
  const rows = await db.query<{
    namespace: string;
    stream: string;
    version: number;
    data: unknown;
    blob_uri: string | null;
  }>("select namespace, stream, version, data, blob_uri from states where connection_id = $1", [connectionId]);
  const map = new Map<string, StreamState>();
  for (const row of rows.rows) {
    let data = row.data as never;
    if (row.blob_uri) {
      if (!blobs) throw new Error(`state for ${row.namespace}.${row.stream} is stored in a blob and no blob store is configured`);
      data = JSON.parse(await blobs.get(row.blob_uri)) as never;
    }
    map.set(`${row.namespace}.${row.stream}`, { version: row.version, data });
  }
  return map;
}

export async function saveState(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  state: StreamState,
  options: { blobs?: BlobWriter; thresholdBytes?: number; fence?: LeaseFence } = {},
): Promise<void> {
  const threshold =
    options.thresholdBytes ?? Number(process.env.GASBYTE_STATE_BLOB_THRESHOLD ?? DEFAULT_STATE_BLOB_THRESHOLD);
  const serialized = JSON.stringify(state.data);
  if (options.blobs && Buffer.byteLength(serialized) > threshold) {
    const uri = await options.blobs.put(stateBlobKey(connectionId, namespace, stream, serialized), serialized);
    await writeStateRow(db, connectionId, namespace, stream, state.version, null, uri, options.fence);
    return;
  }
  await writeStateRow(db, connectionId, namespace, stream, state.version, state.data, null, options.fence);
}

async function writeStateRow(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  version: number,
  data: unknown,
  blobUri: string | null,
  fence?: LeaseFence,
): Promise<void> {
  if (!fence) {
    await db.query(
      `insert into states (connection_id, namespace, stream, version, data, blob_uri, updated_at)
       values ($1, $2, $3, $4, $5, $6, now())
       on conflict (connection_id, namespace, stream)
       do update set version = excluded.version, data = excluded.data,
         blob_uri = excluded.blob_uri, updated_at = now()`,
      [connectionId, namespace, stream, version, data, blobUri],
    );
    return;
  }
  const result = await db.query(
    `with lease as (
       select j.id from jobs j
       where j.id = $7 and j.connection_id = $1 and j.attempts = $8
         and j.lease_id = $9::uuid and j.status = 'running'
         and j.lease_expires_at > now()
       for update
     )
     insert into states (connection_id, namespace, stream, version, data, blob_uri, updated_at)
     select $1, $2, $3, $4, $5, $6, now() from lease
     on conflict (connection_id, namespace, stream)
     do update set version = excluded.version, data = excluded.data,
       blob_uri = excluded.blob_uri, updated_at = now()
     returning 1`,
    [connectionId, namespace, stream, version, data, blobUri, fence.jobId, fence.attempt, fence.leaseId],
  );
  if ((result.rowCount ?? 0) === 0) {
    throw new ConnectorError("platform", "lease lost; another worker owns this job");
  }
}

export async function deleteState(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
): Promise<void> {
  await db.query("delete from states where connection_id = $1 and namespace = $2 and stream = $3", [
    connectionId,
    namespace,
    stream,
  ]);
}

export interface CdcStatus {
  slot: string;
  lastLsn: string;
  lagSeconds: number;
}

export async function saveCdcStatus(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  status: CdcStatus,
): Promise<void> {
  await db.query(
    `insert into cdc_status (connection_id, namespace, stream, slot, last_lsn, lag_seconds, updated_at)
     values ($1, $2, $3, $4, $5, $6, now())
     on conflict (connection_id, namespace, stream) do update set
       slot = excluded.slot,
       last_lsn = excluded.last_lsn,
       lag_seconds = excluded.lag_seconds,
       updated_at = now()`,
    [connectionId, namespace, stream, status.slot, status.lastLsn, status.lagSeconds],
  );
}

export type SecretKind = "string" | "number" | "json";

export interface SecretRow {
  /** Immutable reference key used by `secret://key`. Stored in the legacy `name` column. */
  key: string;
  /** Editable, human-readable label. */
  name: string;
  kind: SecretKind;
  description: string;
  updated_by: string;
  updated_at: Date;
}

const SECRET_SELECT = `select name as key, coalesce(nullif(label, ''), name) as name,
  kind, description, updated_by, updated_at from secrets`;

export async function putSecret(
  db: Db,
  workspaceId: string,
  key: string,
  name: string,
  encrypted: EncryptedValue,
  kind: SecretKind = "string",
  description = "",
  updatedBy = "",
): Promise<void> {
  await db.query(
    `insert into secrets (workspace_id, name, label, encrypted, kind, description, updated_by)
     values ($1, $2, $3, $4, $5, $6, $7)
     on conflict (workspace_id, name) do update set label = excluded.label,
       encrypted = excluded.encrypted, kind = excluded.kind,
       description = excluded.description, updated_by = excluded.updated_by, updated_at = now()`,
    [workspaceId, key, name, encrypted, kind, description, updatedBy],
  );
}

export async function loadSecrets(db: Db, workspaceId: string): Promise<Map<string, EncryptedValue>> {
  const rows = await db.query<{ key: string; encrypted: EncryptedValue }>(
    "select name as key, encrypted from secrets where workspace_id = $1",
    [workspaceId],
  );
  return new Map(rows.rows.map((row) => [row.key, row.encrypted]));
}

export async function listSecrets(db: Db, workspaceId: string): Promise<SecretRow[]> {
  const rows = await db.query<SecretRow>(
    `${SECRET_SELECT} where workspace_id = $1
     order by coalesce(nullif(label, ''), name), name`,
    [workspaceId],
  );
  return rows.rows;
}

export async function getSecret(db: Db, workspaceId: string, key: string): Promise<SecretRow | null> {
  const rows = await db.query<SecretRow>(
    `${SECRET_SELECT} where workspace_id = $1 and name = $2`,
    [workspaceId, key],
  );
  return rows.rows[0] ?? null;
}

/** The key and kind are fixed; update the encrypted value, label and/or description. */
export async function updateSecret(
  db: Db,
  workspaceId: string,
  key: string,
  changes: { name?: string; encrypted?: EncryptedValue; description?: string; updatedBy?: string },
): Promise<boolean> {
  const assignments: string[] = [];
  const values: unknown[] = [workspaceId, key];
  if (changes.name !== undefined) {
    values.push(changes.name);
    assignments.push(`label = $${values.length}`);
  }
  if (changes.encrypted !== undefined) {
    values.push(changes.encrypted);
    assignments.push(`encrypted = $${values.length}`);
  }
  if (changes.description !== undefined) {
    values.push(changes.description);
    assignments.push(`description = $${values.length}`);
  }
  if (assignments.length === 0) return false;
  if (changes.encrypted !== undefined) {
    if (changes.updatedBy !== undefined) {
      values.push(changes.updatedBy);
      assignments.push(`updated_by = $${values.length}`);
    }
    assignments.push("updated_at = now()");
  }
  const result = await db.query(
    `update secrets set ${assignments.join(", ")} where workspace_id = $1 and name = $2`,
    values,
  );
  return (result.rowCount ?? 0) > 0;
}

export async function deleteSecret(db: Db, workspaceId: string, key: string): Promise<boolean> {
  const result = await db.query("delete from secrets where workspace_id = $1 and name = $2", [workspaceId, key]);
  return (result.rowCount ?? 0) > 0;
}

export async function appendLog(
  db: Db,
  jobId: string,
  attempt: number,
  level: string,
  message: string,
): Promise<void> {
  await db.query("insert into job_logs (job_id, attempt, level, message) values ($1, $2, $3, $4)", [
    jobId,
    attempt,
    level,
    message,
  ]);
  await notify(db, NOTIFY_CHANNELS.jobUpdates, jobId);
}

export async function appendLogs(
  db: Db,
  jobId: string,
  attempt: number,
  entries: Array<{ level: string; message: string }>,
): Promise<void> {
  if (entries.length === 0) return;
  await db.query(
    `insert into job_logs (job_id, attempt, level, message)
     select $1, $2, entry.level, entry.message
     from unnest($3::text[], $4::text[]) with ordinality as entry(level, message, ord)
     order by entry.ord`,
    [jobId, attempt, entries.map((entry) => entry.level), entries.map((entry) => entry.message)],
  );
  await notify(db, NOTIFY_CHANNELS.jobUpdates, jobId);
}

export async function listLogs(
  db: Db,
  jobId: string,
  options: { afterId?: number; limit?: number } = {},
): Promise<JobLogRow[]> {
  return (
    await db.query<JobLogRow>(
      `select * from job_logs where job_id = $1 and id > $2 order by id limit $3`,
      [jobId, options.afterId ?? 0, Math.min(options.limit ?? 500, 2000)],
    )
  ).rows;
}

export interface AuditInput {
  workspaceId?: string | null;
  actor?: string;
  role?: string | null;
  authMode?: string | null;
  action: string;
  objectType?: string | null;
  objectId?: string | null;
  detail?: JsonObject | null;
  method?: string | null;
  path?: string | null;
  status?: number | null;
  requestId?: string | null;
  durationMs?: number | null;
}

export async function audit(db: Db, input: AuditInput): Promise<number> {
  const result = await db.query<{ id: number }>(
    `insert into audit_log
       (workspace_id, actor, role, auth_mode, action, object_type, object_id, detail,
        method, path, status, request_id, duration_ms)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
     returning id`,
    [
      input.workspaceId ?? null,
      input.actor ?? "api",
      input.role ?? null,
      input.authMode ?? null,
      input.action,
      input.objectType ?? null,
      input.objectId ?? null,
      input.detail ?? null,
      input.method ?? null,
      input.path ?? null,
      input.status ?? null,
      input.requestId ?? null,
      input.durationMs ?? null,
    ],
  );
  return result.rows[0]!.id;
}

export interface AuditActionUpdate {
  action?: string;
  objectType?: string | null;
  objectId?: string | null;
  detail?: JsonObject | null;
}

/** Enrich the request-level audit row with the handler's semantic action. */
export async function updateAuditAction(db: Db, id: number, input: AuditActionUpdate): Promise<void> {
  await db.query(
    `update audit_log
     set action = coalesce($2, action),
         object_type = coalesce($3, object_type),
         object_id = coalesce($4, object_id),
         detail = coalesce($5, detail)
     where id = $1`,
    [id, input.action ?? null, input.objectType ?? null, input.objectId ?? null, input.detail ?? null],
  );
}

export async function finishAudit(db: Db, id: number, status: number, durationMs: number): Promise<void> {
  await db.query("update audit_log set status = $2, duration_ms = $3 where id = $1", [id, status, durationMs]);
}

export async function seedConnectorDefs(
  db: Db,
  specs: Array<{
    name: string;
    actorType: "source" | "destination";
    version: string;
    protocolVersion: string;
    connectionSpecification: unknown;
    capabilities: unknown;
    description?: string;
    supportLevel?: string;
  }>,
): Promise<void> {
  for (const spec of specs) {
    await db.query(
      `insert into connector_defs
         (name, actor_type, version, protocol_version, spec, capabilities,
          builtin, description, support_level, updated_at)
       values ($1, $2, $3, $4, $5, $6, true, $7, $8, now())
       on conflict (name) do update set
         actor_type = excluded.actor_type,
         version = excluded.version,
         protocol_version = excluded.protocol_version,
         spec = excluded.spec,
         capabilities = excluded.capabilities,
         builtin = true,
         description = excluded.description,
         support_level = excluded.support_level,
         manifest = null,
         updated_at = now()`,
      [
        spec.name,
        spec.actorType,
        spec.version,
        spec.protocolVersion,
        JSON.stringify({
          connectionSpecification: spec.connectionSpecification,
          version: spec.version,
        }),
        JSON.stringify(spec.capabilities),
        spec.description ?? null,
        spec.supportLevel ?? "certified",
      ],
    );
  }
}

export async function updateStreamSchema(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  schema: JsonSchema,
  isResumable: boolean,
): Promise<void> {
  await db.query(
    `update stream_configs
     set schema = $4, is_resumable = $5, updated_at = now()
     where connection_id = $1 and namespace = $2 and stream = $3`,
    [connectionId, namespace, stream, schema, isResumable],
  );
}

export async function updateConnectionSettings(
  db: Db,
  connectionId: string,
  input: {
    name?: string;
    status?: "active" | "paused";
    schemaPolicy?: ConnectionRow["schema_policy"];
    schedule?: ConnectionRow["schedule"];
    autoBackfill?: boolean;
  },
): Promise<ConnectionRow | null> {
  const row = await db.query<ConnectionRow>(
    `update connections set
       name = coalesce($2, name),
       status = coalesce($3, status),
       schema_policy = coalesce($4, schema_policy),
       schedule = coalesce($5::jsonb, schedule),
       auto_backfill = coalesce($6, auto_backfill),
       updated_at = now()
     where id = $1
     returning *`,
    [
      connectionId,
      input.name ?? null,
      input.status ?? null,
      input.schemaPolicy ?? null,
      input.schedule === undefined ? null : JSON.stringify(input.schedule),
      input.autoBackfill ?? null,
    ],
  );
  return row.rows[0] ?? null;
}

export async function setNextRunAt(db: Db, connectionId: string, nextRunAt: Date | null): Promise<void> {
  await db.query("update connections set next_run_at = $2, updated_at = now() where id = $1", [connectionId, nextRunAt]);
}

export async function setLastSchemaCheck(db: Db, connectionId: string, at: Date): Promise<void> {
  await db.query("update connections set last_schema_check_at = $2, updated_at = now() where id = $1", [
    connectionId,
    at,
  ]);
}

export async function setPendingSchema(
  db: Db,
  connectionId: string,
  catalog: Catalog,
  diff: unknown,
): Promise<void> {
  await db.query(
    "update connections set pending_catalog = $2, pending_diff = $3, updated_at = now() where id = $1",
    [connectionId, catalog, diff],
  );
}

export async function clearPendingSchema(db: Db, connectionId: string): Promise<void> {
  await db.query("update connections set pending_catalog = null, pending_diff = null, updated_at = now() where id = $1", [
    connectionId,
  ]);
}

export async function insertStreamConfigIfMissing(
  db: Db,
  connectionId: string,
  stream: NewStreamConfig,
): Promise<void> {
  await db.query(
    `insert into stream_configs
       (connection_id, namespace, stream, selected, read_mode, write_mode, cursor_field,
        primary_keys, selected_fields, column_renames, schema, is_resumable, hashed_fields, delete_mode)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
     on conflict (connection_id, namespace, stream) do update set
       schema = excluded.schema, is_resumable = excluded.is_resumable, updated_at = now()`,
    [
      connectionId,
      stream.namespace,
      stream.stream,
      stream.selected,
      stream.readMode,
      stream.writeMode,
      stream.cursorField,
      stream.primaryKeys,
      stream.selectedFields,
      stream.columnRenames ?? {},
      stream.schema,
      stream.isResumable,
      stream.hashedFields ?? [],
      stream.deleteMode ?? "soft",
    ],
  );
}

export async function setStreamSelected(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  selected: boolean,
): Promise<void> {
  await db.query(
    `update stream_configs set selected = $4, updated_at = now()
     where connection_id = $1 and namespace = $2 and stream = $3`,
    [connectionId, namespace, stream, selected],
  );
}

export interface StreamConfigPatch {
  selected?: boolean;
  readMode?: ReadMode;
  writeMode?: "append" | "overwrite" | "append_deduped" | "overwrite_deduped";
  cursorField?: string | null;
  primaryKeys?: string[];
  selectedFields?: string[] | null;
  columnRenames?: Record<string, string>;
  hashedFields?: string[];
  deleteMode?: DeleteMode;
}

export async function updateStreamConfigRow(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  patch: StreamConfigPatch,
): Promise<StreamConfigRow | null> {
  const sets: string[] = [];
  const params: unknown[] = [connectionId, namespace, stream];
  const add = (column: string, value: unknown): void => {
    params.push(value);
    sets.push(`${column} = $${params.length}`);
  };
  if (patch.selected !== undefined) add("selected", patch.selected);
  if (patch.readMode !== undefined) add("read_mode", patch.readMode);
  if (patch.writeMode !== undefined) add("write_mode", patch.writeMode);
  if (patch.cursorField !== undefined) add("cursor_field", patch.cursorField);
  if (patch.primaryKeys !== undefined) add("primary_keys", patch.primaryKeys);
  if (patch.selectedFields !== undefined) add("selected_fields", patch.selectedFields);
  if (patch.columnRenames !== undefined) add("column_renames", patch.columnRenames);
  if (patch.hashedFields !== undefined) add("hashed_fields", patch.hashedFields);
  if (patch.deleteMode !== undefined) add("delete_mode", patch.deleteMode);
  if (sets.length === 0) {
    const existing = await db.query<StreamConfigRow>(
      "select * from stream_configs where connection_id = $1 and namespace = $2 and stream = $3",
      [connectionId, namespace, stream],
    );
    return existing.rows[0] ?? null;
  }
  const row = await db.query<StreamConfigRow>(
    `update stream_configs set ${sets.join(", ")}, updated_at = now()
     where connection_id = $1 and namespace = $2 and stream = $3
     returning *`,
    params,
  );
  return row.rows[0] ?? null;
}

export interface ApiTokenRow {
  id: string;
  workspace_id: string;
  name: string;
  token_hash: string;
  role: "admin" | "editor" | "viewer";
  created_at: Date;
  last_used_at: Date | null;
}

export async function createApiToken(
  db: Db,
  workspaceId: string,
  input: { name: string; role: ApiTokenRow["role"]; tokenHash: string },
): Promise<ApiTokenRow> {
  const row = await db.query<ApiTokenRow>(
    `insert into api_tokens (id, workspace_id, name, token_hash, role)
     values ($1, $2, $3, $4, $5) returning *`,
    [randomUUID(), workspaceId, input.name, input.tokenHash, input.role],
  );
  return row.rows[0]!;
}

export async function listApiTokens(db: Db, workspaceId: string): Promise<ApiTokenRow[]> {
  return (
    await db.query<ApiTokenRow>("select * from api_tokens where workspace_id = $1 order by created_at", [workspaceId])
  ).rows;
}

export async function deleteApiToken(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from api_tokens where workspace_id = $1 and id = $2", [workspaceId, id]);
  return (result.rowCount ?? 0) > 0;
}

export async function findTokenByHash(db: Db, tokenHash: string): Promise<ApiTokenRow | null> {
  const row = await db.query<ApiTokenRow>("select * from api_tokens where token_hash = $1", [tokenHash]);
  return row.rows[0] ?? null;
}

export async function touchApiToken(db: Db, id: string): Promise<void> {
  await db.query("update api_tokens set last_used_at = now() where id = $1", [id]);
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
  ts: Date;
}

export interface AuditFilters {
  limit?: number;
  offset?: number;
  actor?: string | string[];
  action?: string | string[];
  objectType?: string;
  objectId?: string;
  status?: number;
  from?: Date;
  to?: Date;
}

export interface AuditPage {
  audit: AuditRow[];
  hasMore: boolean;
}

export async function listAudit(
  db: Db,
  workspaceId: string,
  filters: AuditFilters = {},
): Promise<AuditPage> {
  const values: unknown[] = [workspaceId];
  let sql = "select * from audit_log where workspace_id = $1";
  if (filters.actor) {
    const actors = Array.isArray(filters.actor) ? filters.actor : [filters.actor];
    values.push(actors);
    sql += ` and actor = any($${values.length}::text[])`;
  }
  if (filters.action) {
    const actions = Array.isArray(filters.action) ? filters.action : [filters.action];
    values.push(actions);
    sql += ` and action = any($${values.length}::text[])`;
  }
  if (filters.objectType) {
    values.push(filters.objectType);
    sql += ` and object_type = $${values.length}`;
  }
  if (filters.objectId) {
    values.push(`%${filters.objectId}%`);
    sql += ` and object_id ilike $${values.length}`;
  }
  if (filters.status !== undefined) {
    values.push(filters.status);
    sql += ` and status = $${values.length}`;
  }
  if (filters.from) {
    values.push(filters.from);
    sql += ` and ts >= $${values.length}`;
  }
  if (filters.to) {
    values.push(filters.to);
    sql += ` and ts <= $${values.length}`;
  }
  const limit = Math.min(Math.max(filters.limit ?? 100, 1), 200);
  values.push(limit + 1);
  sql += ` order by id desc limit $${values.length}`;
  const offset = Math.max(filters.offset ?? 0, 0);
  if (offset > 0) {
    values.push(offset);
    sql += ` offset $${values.length}`;
  }
  const rows = (await db.query<AuditRow>(sql, values)).rows;
  return { audit: rows.slice(0, limit), hasMore: rows.length > limit };
}

/** Distinct actor and action values for the audit filter dropdowns. */
export async function listAuditFilterOptions(
  db: Db,
  workspaceId: string,
  limit = 500,
): Promise<{ actors: string[]; actions: string[] }> {
  const [actors, actions] = await Promise.all([
    db.query<{ value: string }>(
      `select distinct actor as value from audit_log
       where workspace_id = $1
       order by value
       limit $2`,
      [workspaceId, limit],
    ),
    db.query<{ value: string }>(
      `select distinct action as value from audit_log
       where workspace_id = $1
       order by value
       limit $2`,
      [workspaceId, limit],
    ),
  ]);
  return {
    actors: actors.rows.map((row) => row.value),
    actions: actions.rows.map((row) => row.value),
  };
}

export async function deleteLogsBefore(db: Queryable, days: number): Promise<number> {
  if (!(days > 0)) return 0;
  const result = await db.query(
    "delete from job_logs where ts < now() - ($1 || ' days')::interval",
    [String(Math.max(1, days))],
  );
  return result.rowCount ?? 0;
}

export async function deleteTerminalJobsBefore(db: Queryable, days: number): Promise<number> {
  if (!(days > 0)) return 0;
  const result = await db.query(
    `delete from jobs
     where status in ('succeeded', 'failed', 'cancelled')
       and coalesce(finished_at, created_at) < now() - ($1 || ' days')::interval`,
    [String(days)],
  );
  return result.rowCount ?? 0;
}

export async function deleteQualityResultsBefore(db: Queryable, days: number): Promise<number> {
  if (!(days > 0)) return 0;
  const result = await db.query(
    "delete from quality_results where checked_at < now() - ($1 || ' days')::interval",
    [String(days)],
  );
  return result.rowCount ?? 0;
}

export async function deleteAuditBefore(db: Queryable, days: number): Promise<number> {
  if (!(days > 0)) return 0;
  const result = await db.query(
    "delete from audit_log where ts < now() - ($1 || ' days')::interval",
    [String(days)],
  );
  return result.rowCount ?? 0;
}

export async function setConnectionStatus(
  db: Db,
  connectionId: string,
  status: "active" | "paused",
): Promise<void> {
  await db.query("update connections set status = $2, updated_at = now() where id = $1", [connectionId, status]);
}
