import type { Db } from "../db/client.ts";
import type { ConnectionBundle, ConnectionRow, StreamConfigRow } from "../db/repo.ts";
import {
  audit,
  clearPendingSchema,
  getConnection,
  getConnectionBundle,
  getDestination,
  getSource,
  insertStreamConfigIfMissing,
  setConnectionStatus,
  setLastSchemaCheck,
  setPendingSchema,
  setStreamSelected,
  updateDiscoveredCatalog,
  updateStreamSchema,
} from "../db/repo.ts";
import type { Catalog, ConfiguredStream, JsonValue } from "../core/types.ts";
import { diffCatalog, flattenPrimaryKey, type CatalogDiff } from "../core/catalog.ts";
import { stableHash, toJsonValue } from "../core/json.ts";
import { ConnectorError } from "../core/errors.ts";
import { emitEventSafe } from "../db/event-repo.ts";
import type { JsonObject } from "../core/types.ts";

export type SchemaPolicy = ConnectionRow["schema_policy"];

export interface SchemaEvaluation {
  status: "clean" | "applied" | "pending" | "paused";
  diff: CatalogDiff;
  catalog: Catalog;
  schemaHash: string;
}

export interface SchemaDeps {
  db: Db;
}

function configuredFromRow(row: StreamConfigRow): ConfiguredStream {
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

function diffFor(bundle: ConnectionBundle, catalog: Catalog): CatalogDiff {
  return diffCatalog(bundle.connection.discovered_catalog, catalog, bundle.streams.map(configuredFromRow));
}

async function applyCatalog(
  db: Db,
  bundle: ConnectionBundle,
  catalog: Catalog,
  options: { includeNewStreams: boolean; deselectRemoved: boolean },
): Promise<string> {
  const schemaHash = stableHash(toJsonValue(catalog));
  for (const stream of catalog.streams) {
    const existing = bundle.streams.find(
      (row) => row.namespace === stream.namespace && row.stream === stream.name,
    );
    if (existing) {
      await updateStreamSchema(db, bundle.connection.id, stream.namespace, stream.name, stream.jsonSchema, stream.isResumable);
      continue;
    }
    if (!options.includeNewStreams) continue;
    await insertStreamConfigIfMissing(db, bundle.connection.id, {
      namespace: stream.namespace,
      stream: stream.name,
      selected: true,
      readMode: "full_refresh",
      writeMode: "append",
      cursorField: null,
      primaryKeys: flattenPrimaryKey(stream.primaryKey),
      selectedFields: null,
      schema: stream.jsonSchema,
      isResumable: stream.isResumable,
    });
  }

  if (options.deselectRemoved) {
    for (const row of bundle.streams) {
      const stillPresent = catalog.streams.some(
        (stream) => stream.namespace === row.namespace && stream.name === row.stream,
      );
      if (!stillPresent) await setStreamSelected(db, bundle.connection.id, row.namespace, row.stream, false);
    }
  }

  await updateDiscoveredCatalog(db, bundle.connection.id, catalog, schemaHash);
  await clearPendingSchema(db, bundle.connection.id);
  await setLastSchemaCheck(db, bundle.connection.id, new Date());
  return schemaHash;
}

async function withSchemaLock<T>(
  db: Db,
  connectionId: string,
  fn: (db: Db) => Promise<T>,
): Promise<T> {
  return db.transaction(async (client) => {
    await client.query(
      "select pg_advisory_xact_lock(hashtext('gasbyte:schema:' || $1::text))",
      [connectionId],
    );
    return fn(client as unknown as Db);
  });
}

/** Read a bundle on a single transaction client without concurrent queries. */
async function loadBundleOnClient(
  db: Db,
  workspaceId: string,
  connectionRef: string,
): Promise<ConnectionBundle | null> {
  const connection = await getConnection(db, workspaceId, connectionRef);
  if (!connection) return null;
  const source = await getSource(db, workspaceId, connection.source_id);
  const destination = await getDestination(db, workspaceId, connection.destination_id);
  if (!source || !destination) return null;
  const streams = await db.query<StreamConfigRow>(
    "select * from stream_configs where connection_id = $1 order by namespace, stream",
    [connection.id],
  );
  return { connection, source, destination, streams: streams.rows };
}

/**
 * Evaluate discovered catalog against the connection's policy.
 * `manual` stores a pending diff; `pause` pauses on any change; breaking changes always pause.
 */
export async function evaluateCatalog(
  deps: SchemaDeps,
  bundle: ConnectionBundle,
  catalog: Catalog,
): Promise<SchemaEvaluation> {
  return withSchemaLock(deps.db, bundle.connection.id, async (db) => {
    const current =
      (await loadBundleOnClient(db, bundle.connection.workspace_id, bundle.connection.id)) ?? bundle;
    return evaluateCatalogLocked({ db }, current, catalog);
  });
}

async function evaluateCatalogLocked(
  deps: SchemaDeps,
  bundle: ConnectionBundle,
  catalog: Catalog,
): Promise<SchemaEvaluation> {
  const diff = diffFor(bundle, catalog);
  const schemaHash = stableHash(toJsonValue(catalog));
  const policy = bundle.connection.schema_policy;

  if (diff.changes.length === 0) {
    if (bundle.connection.pending_catalog) await clearPendingSchema(deps.db, bundle.connection.id);
    await setLastSchemaCheck(deps.db, bundle.connection.id, new Date());
    return { status: "clean", diff, catalog, schemaHash };
  }

  if (diff.breaking || policy === "pause") {
    await setPendingSchema(deps.db, bundle.connection.id, catalog, diff);
    await setConnectionStatus(deps.db, bundle.connection.id, "paused");
    await setLastSchemaCheck(deps.db, bundle.connection.id, new Date());
    await audit(deps.db, {
      workspaceId: bundle.connection.workspace_id,
      action: "schema.pause",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { changes: diff.changes.length, breaking: diff.breaking },
    });
    await emitEventSafe(deps.db, {
      type: "schema.change_blocked",
      workspaceId: bundle.connection.workspace_id,
      connectionId: bundle.connection.id,
      data: {
        connection: { id: bundle.connection.id, name: bundle.connection.name },
        status: "paused",
        breaking: diff.breaking,
        diff: diff as unknown as JsonObject,
      },
    });
    await emitEventSafe(deps.db, {
      type: "connection.paused",
      workspaceId: bundle.connection.workspace_id,
      connectionId: bundle.connection.id,
      data: {
        connection: { id: bundle.connection.id, name: bundle.connection.name },
        reason: "schema_change",
      },
    });
    return { status: "paused", diff, catalog, schemaHash };
  }

  if (policy === "manual") {
    await setPendingSchema(deps.db, bundle.connection.id, catalog, diff);
    await setLastSchemaCheck(deps.db, bundle.connection.id, new Date());
    await emitEventSafe(deps.db, {
      type: "schema.change_pending",
      workspaceId: bundle.connection.workspace_id,
      connectionId: bundle.connection.id,
      data: {
        connection: { id: bundle.connection.id, name: bundle.connection.name },
        status: "pending",
        breaking: false,
        diff: diff as unknown as JsonObject,
      },
    });
    return { status: "pending", diff, catalog, schemaHash };
  }

  const appliedHash = await applyCatalog(deps.db, bundle, catalog, {
    includeNewStreams: policy === "propagate_all",
    deselectRemoved: policy === "propagate_all",
  });
  await audit(deps.db, {
    workspaceId: bundle.connection.workspace_id,
    action: "schema.apply",
    objectType: "connection",
    objectId: bundle.connection.id,
    detail: { policy, changes: diff.changes.length },
  });
  await emitEventSafe(deps.db, {
    type: "schema.change_applied",
    workspaceId: bundle.connection.workspace_id,
    connectionId: bundle.connection.id,
    data: {
      connection: { id: bundle.connection.id, name: bundle.connection.name },
      status: "applied",
      changes: diff.changes.length,
      breaking: diff.breaking,
      diff: diff as unknown as JsonObject,
    },
  });
  return { status: "applied", diff, catalog, schemaHash: appliedHash };
}

/** Approve the stored pending catalog. New streams are opt-in. */
export async function applyPendingSchema(
  deps: SchemaDeps,
  workspaceId: string,
  connectionRef: string,
  includeNewStreams = false,
): Promise<{ bundle: ConnectionBundle; evaluation: SchemaEvaluation }> {
  const initial = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!initial) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
  return withSchemaLock(deps.db, initial.connection.id, async (db) => {
    const bundle = await loadBundleOnClient(db, workspaceId, connectionRef);
    if (!bundle) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
    if (!bundle.connection.pending_catalog) {
      throw new ConnectorError("config", "no pending schema changes to apply");
    }
    const catalog = bundle.connection.pending_catalog;
    const diff = diffFor(bundle, catalog);
    const schemaHash = await applyCatalog(db, bundle, catalog, {
      includeNewStreams,
      deselectRemoved: false,
    });
    await audit(db, {
      workspaceId,
      action: "schema.approve",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { changes: diff.changes.length, includeNewStreams },
    });
    await emitEventSafe(db, {
      type: "schema.change_applied",
      workspaceId,
      connectionId: bundle.connection.id,
      data: {
        connection: { id: bundle.connection.id, name: bundle.connection.name },
        status: "applied",
        changes: diff.changes.length,
        breaking: diff.breaking,
        diff: diff as unknown as JsonObject,
      },
    });
    const updated = await loadBundleOnClient(db, workspaceId, connectionRef);
    if (!updated) throw new ConnectorError("platform", "connection disappeared while applying schema");
    return { bundle: updated, evaluation: { status: "applied", diff, catalog, schemaHash } };
  });
}

/**
 * Called before a sync. Re-discovers at most once per `GASBYTE_SCHEMA_CHECK_SECONDS`
 * (default 24h). Pending or paused changes block the sync with a schema error.
 */
export async function maybeCheckSchema(
  deps: SchemaDeps,
  bundle: ConnectionBundle,
  discover: () => Promise<Catalog>,
): Promise<{ bundle: ConnectionBundle; evaluation: SchemaEvaluation | null }> {
  if (bundle.connection.pending_catalog) {
    throw new ConnectorError(
      "schema",
      "source schema changed; review the pending diff and apply it (gb connection apply-schema or the UI)",
    );
  }
  const intervalSeconds = Number(process.env.GASBYTE_SCHEMA_CHECK_SECONDS ?? 86_400);
  const last = bundle.connection.last_schema_check_at?.getTime() ?? 0;
  if (Date.now() - last < intervalSeconds * 1000) return { bundle, evaluation: null };

  const catalog = await discover();
  const evaluation = await evaluateCatalog(deps, bundle, catalog);
  if (evaluation.status === "pending") {
    throw new ConnectorError(
      "schema",
      "source schema changed; review the pending diff and apply it (gb connection apply-schema or the UI)",
    );
  }
  if (evaluation.status === "paused") {
    throw new ConnectorError("schema", "source schema changed and paused the connection; resolve the diff and resume");
  }
  if (evaluation.status === "applied") {
    const refreshed = await getConnectionBundle(deps.db, bundle.connection.workspace_id, bundle.connection.id);
    if (refreshed) return { bundle: refreshed, evaluation };
  }
  return { bundle, evaluation };
}
