import type { Db } from "../db/client.ts";
import type { WorkspaceRow } from "../db/repo.ts";
import { blobKeyFromUri } from "./blob-store.ts";

export const BACKUP_VERSION = 1;

export interface BlobReader {
  get(uri: string): Promise<string>;
}

export interface BlobWriter {
  put(key: string, data: string): Promise<string>;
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
  };
}

async function rows(db: Db, text: string, workspaceId: string): Promise<unknown[]> {
  return (await db.query(text, [workspaceId])).rows;
}

/**
 * Configuration + checkpoint backup. Jobs, attempts, logs and audit stay behind:
 * they are operational history, not state needed to resume a pipeline.
 */
export async function exportWorkspace(
  db: Db,
  workspace: WorkspaceRow,
  blobs?: BlobReader,
): Promise<BackupBundle> {
  const [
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
  ] = await Promise.all([
      rows(db, "select * from sources where workspace_id = $1 order by name", workspace.id),
      rows(db, "select * from destinations where workspace_id = $1 order by name", workspace.id),
      rows(db, "select * from connections where workspace_id = $1 order by name", workspace.id),
      rows(
        db,
        `select sc.* from stream_configs sc join connections c on c.id = sc.connection_id
         where c.workspace_id = $1 order by sc.connection_id, sc.namespace, sc.stream`,
        workspace.id,
      ),
      rows(
        db,
        `select s.* from states s join connections c on c.id = s.connection_id
         where c.workspace_id = $1 order by s.connection_id, s.namespace, s.stream`,
        workspace.id,
      ),
      rows(db, "select * from secrets where workspace_id = $1 order by name", workspace.id),
      rows(db, "select * from alert_channels where workspace_id = $1 order by name", workspace.id),
      rows(
        db,
        `select * from connection_triggers where workspace_id = $1
         order by connection_id, trigger_id`,
        workspace.id,
      ),
      rows(db, "select * from api_tokens where workspace_id = $1 order by name", workspace.id),
      rows(db, "select * from quality_checks where workspace_id = $1 order by stream, name", workspace.id),
      rows(db, "select * from transform_models where workspace_id = $1 order by name", workspace.id),
    ]);

  const blobContents: Record<string, string> = {};
  if (blobs) {
    for (const row of states as Array<{ blob_uri?: string | null }>) {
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
      sources,
      destinations,
      connections,
      stream_configs: streamConfigs,
      states,
      secrets,
      alert_channels: alertChannels,
      connection_triggers: connectionTriggers,
      api_tokens: apiTokens,
      quality_checks: qualityChecks,
      transform_models: transformModels,
    },
  };
}

const TABLES: Array<{ table: string; key: keyof BackupBundle["tables"]; scoped: boolean }> = [
  { table: "sources", key: "sources", scoped: true },
  { table: "destinations", key: "destinations", scoped: true },
  { table: "connections", key: "connections", scoped: true },
  { table: "stream_configs", key: "stream_configs", scoped: false },
  { table: "states", key: "states", scoped: false },
  { table: "secrets", key: "secrets", scoped: true },
  { table: "alert_channels", key: "alert_channels", scoped: true },
  { table: "connection_triggers", key: "connection_triggers", scoped: true },
  { table: "api_tokens", key: "api_tokens", scoped: true },
  { table: "quality_checks", key: "quality_checks", scoped: true },
  { table: "transform_models", key: "transform_models", scoped: true },
];

/**
 * Replace the workspace's configuration with a backup. IDs are preserved, so checkpoints
 * and secrets keep matching. The backup's encryption key must match the instance key.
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
  if (bundle.blobs && Object.keys(bundle.blobs).length > 0) {
    if (!blobs) throw new Error("backup contains blob state but no blob store is configured");
    for (const [key, data] of Object.entries(bundle.blobs)) await blobs.put(key, data);
  }
  const counts: Record<string, number> = {};
  await db.transaction(async (client) => {
    await client.query("delete from connections where workspace_id = $1", [workspaceId]);
    await client.query("delete from sources where workspace_id = $1", [workspaceId]);
    await client.query("delete from destinations where workspace_id = $1", [workspaceId]);
    await client.query("delete from secrets where workspace_id = $1", [workspaceId]);
    await client.query("delete from alert_channels where workspace_id = $1", [workspaceId]);
    await client.query("delete from api_tokens where workspace_id = $1", [workspaceId]);

    for (const entry of TABLES) {
      const sourceRows = bundle.tables[entry.key];
      if (!Array.isArray(sourceRows) || sourceRows.length === 0) {
        counts[entry.table] = 0;
        continue;
      }
      const prepared = sourceRows.map((row) => {
        if (!entry.scoped) return row;
        return { ...(row as Record<string, unknown>), workspace_id: workspaceId };
      }).map((row) => {
        if (entry.table !== "secrets") return row;
        const record = row as Record<string, unknown>;
        return {
          ...record,
          label: record.label ?? record.name ?? "",
          updated_at: record.updated_at ?? record.created_at ?? new Date().toISOString(),
        };
      });
      await client.query(`insert into ${entry.table} select * from json_populate_recordset(null::${entry.table}, $1::json)`, [
        JSON.stringify(prepared),
      ]);
      counts[entry.table] = prepared.length;
    }
  });
  return counts;
}
