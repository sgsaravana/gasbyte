import { createHash } from "node:crypto";
import type { Db, PoolClient } from "../db/client.ts";
import type { WorkspaceRow } from "../db/repo.ts";
import { blobKeyFromUri, stateBlobKey } from "./blob-store.ts";

export const BACKUP_VERSION = 1;

export interface BlobReader {
  get(uri: string): Promise<string>;
}

export interface BlobWriter {
  put(key: string, data: string): Promise<string>;
  get?(uri: string): Promise<string>;
}

export interface BackupBundle {
  version: number;
  exported_at: string;
  workspace: { id: string; name: string };
  blobs?: Record<string, string>;
  tables: {
    sources: unknown[];
    destinations: unknown[];
    connections: unknown[];
    stream_configs: unknown[];
    states: unknown[];
    secrets: unknown[];
    alert_channels: unknown[];
    connection_triggers?: unknown[];
    api_tokens: unknown[];
    quality_checks: unknown[];
    transform_models: unknown[];
    payload_transforms?: unknown[];
    stream_transformations?: unknown[];
    inbound_triggers?: unknown[];
  };
}

type BackupRow = Record<string, unknown>;

interface TableEntry {
  table: string;
  key: keyof BackupBundle["tables"];
  scoped: boolean;
  connectionScoped: boolean;
  conflict: string[];
}

const TABLES: TableEntry[] = [
  { table: "sources", key: "sources", scoped: true, connectionScoped: false, conflict: ["id"] },
  { table: "destinations", key: "destinations", scoped: true, connectionScoped: false, conflict: ["id"] },
  { table: "connections", key: "connections", scoped: true, connectionScoped: false, conflict: ["id"] },
  { table: "stream_configs", key: "stream_configs", scoped: false, connectionScoped: true, conflict: ["connection_id", "namespace", "stream"] },
  { table: "states", key: "states", scoped: false, connectionScoped: true, conflict: ["connection_id", "namespace", "stream"] },
  { table: "secrets", key: "secrets", scoped: true, connectionScoped: false, conflict: ["workspace_id", "name"] },
  { table: "alert_channels", key: "alert_channels", scoped: true, connectionScoped: false, conflict: ["id"] },
  {
    table: "payload_transforms",
    key: "payload_transforms",
    scoped: true,
    connectionScoped: false,
    conflict: ["id"],
  },
  {
    table: "stream_transformations",
    key: "stream_transformations",
    scoped: false,
    connectionScoped: true,
    conflict: ["connection_id", "namespace", "stream"],
  },
  { table: "api_tokens", key: "api_tokens", scoped: true, connectionScoped: false, conflict: ["id"] },
  {
    table: "connection_triggers",
    key: "connection_triggers",
    scoped: true,
    connectionScoped: true,
    conflict: ["connection_id", "trigger_id"],
  },
  { table: "quality_checks", key: "quality_checks", scoped: true, connectionScoped: true, conflict: ["id"] },
  { table: "transform_models", key: "transform_models", scoped: true, connectionScoped: true, conflict: ["id"] },
  { table: "inbound_triggers", key: "inbound_triggers", scoped: true, connectionScoped: true, conflict: ["id"] },
];

function asRows(value: unknown): BackupRow[] {
  if (!Array.isArray(value)) return [];
  return value.map((row) => ({ ...(row as BackupRow) }));
}

function normalizeSecretRow(row: BackupRow): BackupRow {
  const name = row.name ?? "";
  return {
    ...row,
    label: row.label ?? name,
    kind: row.kind ?? "string",
    description: row.description ?? "",
    updated_by: row.updated_by ?? "",
    created_at: row.created_at ?? new Date().toISOString(),
    updated_at: row.updated_at ?? row.created_at ?? new Date().toISOString(),
  };
}

async function stageBlob(blobs: BlobWriter, key: string, data: string): Promise<string> {
  const uri = `blob://${key}`;
  let existing: string | null = null;
  try {
    existing = await blobs.get?.(uri) ?? null;
  } catch {
    existing = null;
  }
  if (existing !== null) {
    if (existing !== data) {
      throw new Error(`refusing to overwrite differing blob at ${key}`);
    }
    return uri;
  }
  return blobs.put(key, data);
}

async function stageBackupBlobs(
  bundle: BackupBundle,
  blobs?: BlobWriter,
): Promise<Map<string, string>> {
  const stateRows = asRows(bundle.tables.states);
  const blobStates = stateRows.filter(
    (row) => typeof row.blob_uri === "string" && row.blob_uri.length > 0,
  );
  const hasBundleBlobs = bundle.blobs !== undefined && Object.keys(bundle.blobs).length > 0;
  if ((blobStates.length > 0 || hasBundleBlobs) && !blobs) {
    throw new Error("backup contains blob state but no blob store is configured");
  }
  const staged = new Map<string, string>();
  if (!blobs) return staged;

  const referencedKeys = new Set<string>();
  for (const row of blobStates) {
    const oldUri = row.blob_uri as string;
    const oldKey = blobKeyFromUri(oldUri);
    referencedKeys.add(oldKey);
    const data = bundle.blobs?.[oldKey];
    if (data === undefined) {
      throw new Error(`backup is missing blob content for ${oldUri}`);
    }
    const key = stateBlobKey(
      String(row.connection_id ?? ""),
      String(row.namespace ?? ""),
      String(row.stream ?? ""),
      data,
    );
    const newUri = await stageBlob(blobs, key, data);
    staged.set(oldUri, newUri);
  }
  if (bundle.blobs) {
    for (const [key, data] of Object.entries(bundle.blobs)) {
      if (referencedKeys.has(key)) continue;
      const digest = createHash("sha256").update(data).digest("hex");
      await stageBlob(blobs, `blobs/${digest}.json`, data);
    }
  }
  return staged;
}

/**
 * Configuration + checkpoint backup. Jobs, attempts, logs, audit, and transformation execution
 * history stay behind: they are operational history, not state needed to resume a pipeline.
 */
export async function exportWorkspace(
  db: Db,
  workspace: WorkspaceRow,
  blobs?: BlobReader,
): Promise<BackupBundle> {
  const snapshot = await db.transaction(async (client) => {
    await client.query("set transaction isolation level repeatable read, read only");
    const q = async (text: string): Promise<unknown[]> => (await client.query(text, [workspace.id])).rows;
    const sources = await q("select * from sources where workspace_id = $1 order by name");
    const destinations = await q("select * from destinations where workspace_id = $1 order by name");
    const connections = await q("select * from connections where workspace_id = $1 order by name");
    const streamConfigs = await q(
      `select sc.* from stream_configs sc join connections c on c.id = sc.connection_id
       where c.workspace_id = $1 order by sc.connection_id, sc.namespace, sc.stream`,
    );
    const states = await q(
      `select s.* from states s join connections c on c.id = s.connection_id
       where c.workspace_id = $1 order by s.connection_id, s.namespace, s.stream`,
    );
    const secrets = await q("select * from secrets where workspace_id = $1 order by name");
    const alertChannels = await q("select * from alert_channels where workspace_id = $1 order by name");
    const connectionTriggers = await q(
      `select * from connection_triggers where workspace_id = $1
       order by connection_id, trigger_id`,
    );
    const apiTokens = await q("select * from api_tokens where workspace_id = $1 order by name");
    const qualityChecks = await q("select * from quality_checks where workspace_id = $1 order by stream, name");
    const transformModels = await q("select * from transform_models where workspace_id = $1 order by name");
    const payloadTransforms = await q("select * from payload_transforms where workspace_id = $1 order by name");
    const streamTransformations = await q(
      `select st.* from stream_transformations st join connections c on c.id = st.connection_id
       where c.workspace_id = $1 order by st.connection_id, st.namespace, st.stream`,
    );
    const inboundTriggers = await q("select * from inbound_triggers where workspace_id = $1 order by name");
    return {
      sources,
      destinations,
      connections,
      streamConfigs,
      states,
      secrets,
      alertChannels,
      connectionTriggers,
      apiTokens,
      qualityChecks,
      transformModels,
      payloadTransforms,
      streamTransformations,
      inboundTriggers,
    };
  });

  const blobContents: Record<string, string> = {};
  if (blobs) {
    for (const row of snapshot.states as Array<{ blob_uri?: string | null }>) {
      if (!row.blob_uri) continue;
      const key = blobKeyFromUri(row.blob_uri);
      blobContents[key] = await blobs.get(row.blob_uri);
    }
  }

  return {
    version: BACKUP_VERSION,
    exported_at: new Date().toISOString(),
    workspace: { id: workspace.id, name: workspace.name },
    ...(Object.keys(blobContents).length > 0 ? { blobs: blobContents } : {}),
    tables: {
      sources: snapshot.sources,
      destinations: snapshot.destinations,
      connections: snapshot.connections,
      stream_configs: snapshot.streamConfigs,
      states: snapshot.states,
      secrets: snapshot.secrets,
      alert_channels: snapshot.alertChannels,
      connection_triggers: snapshot.connectionTriggers,
      api_tokens: snapshot.apiTokens,
      quality_checks: snapshot.qualityChecks,
      transform_models: snapshot.transformModels,
      payload_transforms: snapshot.payloadTransforms,
      stream_transformations: snapshot.streamTransformations,
      inbound_triggers: snapshot.inboundTriggers,
    },
  };
}

async function tableColumns(client: PoolClient, table: string): Promise<string[]> {
  const result = await client.query<{ column_name: string }>(
    `select column_name from information_schema.columns
     where table_schema = 'public' and table_name = $1
     order by ordinal_position`,
    [table],
  );
  return result.rows.map((row) => row.column_name);
}

async function upsertRows(
  client: PoolClient,
  table: string,
  rows: BackupRow[],
  conflict: string[],
): Promise<void> {
  if (rows.length === 0) return;
  const backupKeys = new Set<string>();
  for (const row of rows) {
    for (const key of Object.keys(row)) backupKeys.add(key);
  }
  const columns = (await tableColumns(client, table)).filter((column) => backupKeys.has(column));
  if (columns.length === 0) return;
  const columnList = columns.join(", ");
  const updates = columns
    .filter((column) => !conflict.includes(column))
    .map((column) => `${column} = excluded.${column}`)
    .join(", ");
  const conflictClause = `on conflict (${conflict.join(", ")})`;
  const sql = updates
    ? `insert into ${table} (${columnList})
       select ${columnList} from json_populate_recordset(null::${table}, $1::json)
       ${conflictClause} do update set ${updates}`
    : `insert into ${table} (${columnList})
       select ${columnList} from json_populate_recordset(null::${table}, $1::json)
       ${conflictClause} do nothing`;
  await client.query(sql, [JSON.stringify(rows)]);
}

async function deleteAbsentConnectionTableRows(
  client: PoolClient,
  table: "stream_configs" | "stream_transformations" | "states",
  rows: BackupRow[],
  connectionIds: string[],
): Promise<void> {
  const payload = rows.map((row) => ({
    connection_id: row.connection_id,
    namespace: row.namespace,
    stream: row.stream,
  }));
  await client.query(
    `delete from ${table} existing
     where existing.connection_id = any($1::uuid[])
       and not exists (
         select 1 from json_to_recordset($2::json) as b(connection_id uuid, namespace text, stream text)
         where b.connection_id = existing.connection_id
           and b.namespace = existing.namespace
           and b.stream = existing.stream
       )`,
    [connectionIds, JSON.stringify(payload)],
  );
}

/**
 * Restore configuration derived from a backup while preserving operational history
 * (connections referenced by jobs/attempts/logs/events are never cascade-deleted).
 * IDs are preserved, so checkpoints and secrets keep matching. The backup's
 * encryption key must match the instance key.
 */
export async function importWorkspace(
  db: Db,
  workspaceId: string,
  bundle: BackupBundle,
  blobs?: BlobWriter,
): Promise<Record<string, number>> {
  if (bundle.version !== BACKUP_VERSION) {
    throw new Error(`unsupported backup version ${String(bundle.version)} (expected ${BACKUP_VERSION})`);
  }
  const stagedUris = await stageBackupBlobs(bundle, blobs);
  const counts: Record<string, number> = {};
  for (const entry of TABLES) counts[entry.table] = 0;

  await db.transaction(async (client) => {
    const prepared: Record<string, BackupRow[]> = {};
    let allowedConnectionIds = new Set<string>();

    for (const entry of TABLES) {
      let tableRows = asRows(bundle.tables[entry.key]);
      if (entry.scoped) {
        tableRows = tableRows.map((row) => ({ ...row, workspace_id: workspaceId }));
      }
      if (entry.table === "secrets") {
        tableRows = tableRows.map(normalizeSecretRow);
      }
      if (entry.table === "states") {
        tableRows = tableRows.map((row) => {
          if (typeof row.blob_uri !== "string" || row.blob_uri.length === 0) return row;
          const staged = stagedUris.get(row.blob_uri);
          if (!staged) throw new Error(`backup blob for ${row.blob_uri} was not staged`);
          return { ...row, blob_uri: staged };
        });
      }
      if (entry.connectionScoped) {
        tableRows = tableRows.filter((row) => allowedConnectionIds.has(String(row.connection_id)));
      }
      await upsertRows(client, entry.table, tableRows, entry.conflict);
      prepared[entry.table] = tableRows;
      counts[entry.table] = tableRows.length;

      if (entry.table === "connections") {
        const existing = await client.query<{ id: string }>(
          "select id from connections where workspace_id = $1",
          [workspaceId],
        );
        allowedConnectionIds = new Set(existing.rows.map((row) => row.id));
      }
    }

    const ids = (rows: BackupRow[], field = "id"): string[] =>
      rows.map((row) => String(row[field])).filter((value) => value.length > 0);

    const connectionIds = ids(prepared.connections ?? []);

    // Remove configuration rows absent from the backup, in child-to-parent order,
    // skipping anything that protects operational history.
    const triggerBindings = (prepared.connection_triggers ?? []).map((row) => ({
      connection_id: row.connection_id,
      trigger_id: row.trigger_id,
    }));
    await client.query(
      `delete from connection_triggers ct
       where ct.workspace_id = $1
         and ct.connection_id = any($3::uuid[])
         and not exists (
           select 1 from json_to_recordset($2::json) as b(connection_id uuid, trigger_id uuid)
           where b.connection_id = ct.connection_id and b.trigger_id = ct.trigger_id
         )`,
      [workspaceId, JSON.stringify(triggerBindings), connectionIds],
    );
    await deleteAbsentConnectionTableRows(client, "stream_configs", prepared.stream_configs ?? [], connectionIds);
    await deleteAbsentConnectionTableRows(client, "stream_transformations", prepared.stream_transformations ?? [], connectionIds);
    await deleteAbsentConnectionTableRows(client, "states", prepared.states ?? [], connectionIds);

    const payloadTransformIds = ids(prepared.payload_transforms ?? []);
    await client.query(
      `delete from payload_transforms pt
       where pt.workspace_id = $1
         and not (pt.id = any($2::uuid[]))
         and not exists (select 1 from stream_transformations st where st.transform_id = pt.id)`,
      [workspaceId, payloadTransformIds],
    );

    const checkIds = ids(prepared.quality_checks ?? []);
    await client.query(
      `delete from quality_checks q
       where q.workspace_id = $1
         and q.connection_id = any($3::uuid[])
         and not (q.id = any($2::uuid[]))
         and not exists (select 1 from quality_results r where r.check_id = q.id)`,
      [workspaceId, checkIds, connectionIds],
    );

    const modelIds = ids(prepared.transform_models ?? []);
    await client.query(
      `delete from transform_models tm
       where tm.workspace_id = $1
         and tm.connection_id = any($3::uuid[])
         and not (tm.id = any($2::uuid[]))`,
      [workspaceId, modelIds, connectionIds],
    );

    const inboundIds = ids(prepared.inbound_triggers ?? []);
    await client.query(
      `delete from inbound_triggers it
       where it.workspace_id = $1
         and it.connection_id = any($3::uuid[])
         and not (it.id = any($2::uuid[]))
         and not exists (select 1 from inbound_requests r where r.inbound_id = it.id)`,
      [workspaceId, inboundIds, connectionIds],
    );

    const alertIds = ids(prepared.alert_channels ?? []);
    await client.query(
      `delete from alert_channels ac
       where ac.workspace_id = $1
         and not (ac.id = any($2::uuid[]))
         and not exists (select 1 from event_deliveries d where d.trigger_id = ac.id)
         and not exists (select 1 from connection_triggers ct where ct.trigger_id = ac.id)`,
      [workspaceId, alertIds],
    );

    const tokenIds = ids(prepared.api_tokens ?? []);
    await client.query(
      `delete from api_tokens t
       where t.workspace_id = $1 and not (t.id = any($2::uuid[]))`,
      [workspaceId, tokenIds],
    );

    const secretKeys = (prepared.secrets ?? []).map((row) => String(row.name));
    await client.query(
      `delete from secrets s
       where s.workspace_id = $1 and not (s.name = any($2::text[]))`,
      [workspaceId, secretKeys],
    );

    await client.query(
      `delete from connections c
       where c.workspace_id = $1
         and not (c.id = any($2::uuid[]))
         and not exists (select 1 from jobs j where j.connection_id = c.id)
         and not exists (select 1 from event_log e where e.connection_id = c.id)
         and not exists (select 1 from transform_runs tr where tr.connection_id = c.id)
         and not exists (
           select 1 from quality_checks q join quality_results r on r.check_id = q.id
           where q.connection_id = c.id
         )
         and not exists (
           select 1 from inbound_triggers it join inbound_requests ir on ir.inbound_id = it.id
           where it.connection_id = c.id
         )`,
      [workspaceId, connectionIds],
    );

    const sourceIds = ids(prepared.sources ?? []);
    await client.query(
      `delete from sources s
       where s.workspace_id = $1
         and not (s.id = any($2::uuid[]))
         and not exists (select 1 from connections c where c.source_id = s.id)`,
      [workspaceId, sourceIds],
    );

    const destinationIds = ids(prepared.destinations ?? []);
    await client.query(
      `delete from destinations d
       where d.workspace_id = $1
         and not (d.id = any($2::uuid[]))
         and not exists (select 1 from connections c where c.destination_id = d.id)`,
      [workspaceId, destinationIds],
    );
  });
  return counts;
}
