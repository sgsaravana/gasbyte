import type { Db } from "../db/client.ts";
import type { ConnectionBundle, SourceRow } from "../db/repo.ts";
import {
  audit,
  createConnection,
  getConnectionBundle,
  getDestination,
  getSource,
  insertStreamConfigIfMissing,
  loadSecrets,
  type NewStreamConfig,
} from "../db/repo.ts";
import {
  getPayloadTransform,
  setStreamTransformation,
  type SetStreamTransformationInput,
} from "../db/payload-transform-repo.ts";
import { destinationColumnNames, validateTransformBinding } from "../core/payload-transforms.ts";
import type {
  Catalog,
  ConfiguredStream,
  DestinationConnector,
  JsonObject,
  JsonValue,
  ReadMode,
  StreamSchema,
  SyncMode,
  WriteMode,
} from "../core/types.ts";
import { ConnectorError, publicError } from "../core/errors.ts";
import { assertModeSupported, buildConfiguredStream, flattenPrimaryKey } from "../core/catalog.ts";
import { stableHash, toJsonValue } from "../core/json.ts";
import { nextRunAt, parseSchedule } from "../core/schedule.ts";
import { collectSecretValues, redact, resolveSecretRefs, type SecretLookup } from "../core/crypto.ts";
import { assertRequiredConfig } from "../core/config.ts";
import type { SecretBox } from "../core/crypto.ts";
import { getDestinationConnector, resolveSourceConnector } from "../connectors/registry.ts";
import { evaluateCatalog, type SchemaEvaluation } from "./schema.ts";

export interface ServiceDeps {
  db: Db;
  secretBox: SecretBox;
}

export interface StreamSelection {
  namespace?: string;
  stream: string;
  read?: ReadMode;
  write?: WriteMode;
  cursor?: string | null;
  primaryKeys?: string[] | null;
  selectedFields?: string[] | null;
  columnRenames?: Record<string, string>;
  hashedFields?: string[];
  deleteMode?: "soft" | "hard" | "ignore";
  selected?: boolean;
  transformation?: SetStreamTransformationInput | null;
}

export interface CreateConnectionInput {
  name: string;
  source: string;
  destination: string;
  streams: StreamSelection[];
  schedule?: unknown;
  schemaPolicy?: "propagate_fields" | "propagate_all" | "manual" | "pause";
  autoBackfill?: boolean;
}

async function resolvedConfigs(
  deps: ServiceDeps,
  workspaceId: string,
  source: SourceRow,
  destination: SourceRow,
): Promise<{ sourceConfig: JsonObject; destinationConfig: JsonObject; lookup: SecretLookup; secretValues: string[] }> {
  const secrets = await loadSecrets(deps.db, workspaceId);
  const decrypted = new Map<string, string>();
  for (const [name, encrypted] of secrets) decrypted.set(name, deps.secretBox.decrypt(encrypted));
  const lookup: SecretLookup = (name) => decrypted.get(name) ?? null;
  const sourceConfig = resolveSecretRefs(source.config as JsonValue, lookup);
  const destinationConfig = resolveSecretRefs(destination.config as JsonValue, lookup);
  return {
    sourceConfig: sourceConfig as JsonObject,
    destinationConfig: destinationConfig as JsonObject,
    lookup,
    secretValues: [
      ...collectSecretValues(sourceConfig),
      ...collectSecretValues(destinationConfig),
      ...decrypted.values(),
    ],
  };
}

export async function discoverSource(
  deps: ServiceDeps,
  workspaceId: string,
  sourceRef: string,
): Promise<{ source: SourceRow; catalog: Catalog }> {
  const source = await getSource(deps.db, workspaceId, sourceRef);
  if (!source) throw new ConnectorError("config", `source "${sourceRef}" not found`);
  const { sourceConfig, secretValues } = await resolvedConfigs(deps, workspaceId, source, source);
  const connector = await resolveSourceConnector(deps.db, source.connector);
  try {
    const catalog = await connector.discover(sourceConfig);
    return { source, catalog };
  } catch (error) {
    throw new ConnectorError("config", redact(publicError(error), secretValues), { cause: error });
  }
}

export async function checkConnection(
  deps: ServiceDeps,
  workspaceId: string,
  connectionRef: string,
  log?: (message: string, extra?: JsonObject) => void,
): Promise<{ source: { status: string; message: string }; destination: { status: string; message: string } }> {
  const bundle = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!bundle) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
  let secretValues: string[] = [];
  try {
    const resolved = await resolvedConfigs(deps, workspaceId, bundle.source, bundle.destination);
    secretValues = resolved.secretValues;
    const [sourceConnector, destinationConnector] = await Promise.all([
      resolveSourceConnector(deps.db, bundle.source.connector),
      getDestinationConnector(bundle.destination.connector),
    ]);
    const [sourceCheck, destinationCheck] = await Promise.all([
      sourceConnector.check(resolved.sourceConfig),
      destinationConnector.check(resolved.destinationConfig),
    ]);
    if (sourceCheck.status !== "SUCCEEDED") {
      log?.(`source check failed: ${redact(sourceCheck.message, secretValues)}`, {
        actor: "source",
        connector: bundle.source.connector,
        name: bundle.source.name,
      });
    }
    if (destinationCheck.status !== "SUCCEEDED") {
      log?.(`destination check failed: ${redact(destinationCheck.message, secretValues)}`, {
        actor: "destination",
        connector: bundle.destination.connector,
        name: bundle.destination.name,
      });
    }
    return {
      source: { ...sourceCheck, message: redact(sourceCheck.message, secretValues) },
      destination: { ...destinationCheck, message: redact(destinationCheck.message, secretValues) },
    };
  } catch (error) {
    log?.(`connection check failed: ${redact(publicError(error), secretValues)}`);
    throw error;
  }
}

export async function refreshCatalog(
  deps: ServiceDeps,
  workspaceId: string,
  connectionRef: string,
): Promise<SchemaEvaluation> {
  const bundle = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!bundle) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
  const { sourceConfig, secretValues } = await resolvedConfigs(
    deps,
    workspaceId,
    bundle.source,
    bundle.destination,
  );
  const sourceConnector = await resolveSourceConnector(deps.db, bundle.source.connector);
  let catalog: Catalog;
  try {
    catalog = await sourceConnector.discover(sourceConfig);
  } catch (error) {
    throw new ConnectorError("config", redact(publicError(error), secretValues), { cause: error });
  }
  return evaluateCatalog({ db: deps.db }, bundle, catalog);
}

function buildStreamConfig(
  discovered: StreamSchema,
  selection: StreamSelection,
  destinationConnector: DestinationConnector,
  available: string,
): NewStreamConfig {
  const read = selection.read ?? "full_refresh";
  const write = selection.write ?? "append";
  const syncMode: SyncMode = { read, write };
  const cursor =
    selection.cursor !== undefined
      ? selection.cursor
      : read === "incremental"
        ? (discovered.cursorFields[0] ?? null)
        : null;
  const primaryKeys =
    selection.primaryKeys !== undefined
      ? selection.primaryKeys
      : flattenPrimaryKey(discovered.primaryKey);
  let configured: ConfiguredStream;
  try {
    configured = buildConfiguredStream({
      discovered,
      syncMode,
      cursor,
      primaryKeys,
      selectedFields: selection.selectedFields ?? null,
      columnRenames: selection.columnRenames ?? null,
    });
    assertModeSupported(discovered, syncMode);
  } catch (error) {
    throw new ConnectorError("config", publicError(error), { cause: error });
  }

  const destinationCaps = destinationConnector.spec.capabilities.writeModes ?? [];
  if (!destinationCaps.includes(write)) {
    throw new ConnectorError(
      "config",
      `destination does not support write mode "${write}" (supports: ${destinationCaps.join(", ") || "none"}; stream ${available})`,
    );
  }
  return {
    namespace: configured.namespace,
    stream: configured.name,
    selected: selection.selected ?? true,
    readMode: read,
    writeMode: write,
    cursorField: configured.cursor,
    primaryKeys: configured.primaryKey[0] ?? [],
    selectedFields: configured.selectedFields,
    columnRenames: configured.columnRenames,
    schema: configured.jsonSchema,
    isResumable: configured.isResumable,
    hashedFields: selection.hashedFields ?? [],
    deleteMode: selection.deleteMode ?? "soft",
  };
}

async function validateSelectionTransformation(
  db: Db,
  workspaceId: string,
  input: SetStreamTransformationInput,
  config: NewStreamConfig,
): Promise<void> {
  const definition = await getPayloadTransform(db, workspaceId, input.transformId);
  if (!definition) throw new ConnectorError("config", "transformation not found");
  if (!definition.enabled) {
    throw new ConnectorError("config", `transformation "${definition.name}" is disabled`);
  }
  validateTransformBinding(definition.attributes, {
    mode: input.mode,
    attributeValues: input.attributeValues ?? {},
    destinationColumns: destinationColumnNames({
      selectedFields: config.selectedFields,
      columnRenames: config.columnRenames,
      schema: config.schema,
    }),
    payloadFormat: input.payloadFormat ?? definition.payload_format ?? "object",
    attributeTypes: definition.attribute_types ?? {},
    responseFormat: input.responseFormat ?? "same",
    responseAttribute: input.responseAttribute ?? null,
  });
}

async function persistSelectionTransformations(
  db: Db,
  connectionId: string,
  pairs: Array<{ config: NewStreamConfig; transformation: SetStreamTransformationInput }>,
): Promise<void> {
  for (const pair of pairs) {
    await setStreamTransformation(
      db,
      connectionId,
      pair.config.namespace,
      pair.config.stream,
      pair.transformation,
    );
  }
}

function matchDiscovered(catalog: Catalog, selection: StreamSelection): StreamSchema {
  const discovered = catalog.streams.find(
    (candidate) =>
      candidate.name === selection.stream &&
      (!selection.namespace || candidate.namespace === selection.namespace),
  );
  if (discovered) return discovered;
  const available = catalog.streams.map((candidate) => `${candidate.namespace}.${candidate.name}`).join(", ");
  throw new ConnectorError(
    "config",
    `stream "${selection.namespace ? `${selection.namespace}.` : ""}${selection.stream}" not found in source (available: ${available})`,
  );
}

export async function createConnectionFromSelection(
  deps: ServiceDeps,
  workspaceId: string,
  input: CreateConnectionInput,
): Promise<ConnectionBundle> {
  if (input.streams.length === 0) throw new ConnectorError("config", "select at least one stream");
  const source = await getSource(deps.db, workspaceId, input.source);
  if (!source) throw new ConnectorError("config", `source "${input.source}" not found`);
  const destination = await getDestination(deps.db, workspaceId, input.destination);
  if (!destination) throw new ConnectorError("config", `destination "${input.destination}" not found`);

  const { sourceConfig, destinationConfig, secretValues } = await resolvedConfigs(
    deps,
    workspaceId,
    source,
    destination,
  );
  const sourceConnector = await resolveSourceConnector(deps.db, source.connector);
  const destinationConnector = getDestinationConnector(destination.connector);
  assertRequiredConfig(sourceConnector.spec, sourceConfig);
  assertRequiredConfig(destinationConnector.spec, destinationConfig);

  const destinationCheck = await destinationConnector.check(destinationConfig);
  if (destinationCheck.status !== "SUCCEEDED") {
    throw new ConnectorError(
      "config",
      redact(`destination check failed: ${destinationCheck.message}`, secretValues),
    );
  }

  let catalog: Catalog;
  try {
    catalog = await sourceConnector.discover(sourceConfig);
  } catch (error) {
    throw new ConnectorError("config", redact(publicError(error), secretValues), { cause: error });
  }

  const streams = input.streams.map((selection) => {
    const discovered = matchDiscovered(catalog, selection);
    return buildStreamConfig(
      discovered,
      selection,
      destinationConnector,
      `${discovered.namespace}.${discovered.name}`,
    );
  });
  const pendingTransformations: Array<{
    config: NewStreamConfig;
    transformation: SetStreamTransformationInput;
  }> = [];
  for (let index = 0; index < input.streams.length; index++) {
    const transformation = input.streams[index]!.transformation;
    if (!transformation) continue;
    const config = streams[index]!;
    await validateSelectionTransformation(deps.db, workspaceId, transformation, config);
    pendingTransformations.push({ config, transformation });
  }

  const schedule = parseSchedule(input.schedule ?? { type: "manual" });
  const connection = await createConnection(deps.db, workspaceId, {
    name: input.name,
    sourceId: source.id,
    destinationId: destination.id,
    catalog,
    schemaHash: stableHash(toJsonValue(catalog)),
    streams,
    schedule,
    schemaPolicy: input.schemaPolicy ?? "manual",
    autoBackfill: input.autoBackfill ?? false,
    nextRunAt: nextRunAt(schedule),
    lastSchemaCheckAt: new Date(),
  });
  await audit(deps.db, {
    workspaceId,
    action: "connection.create",
    objectType: "connection",
    objectId: connection.id,
    detail: { name: connection.name, streams: streams.map((stream) => `${stream.namespace}.${stream.stream}`) },
  });
  await persistSelectionTransformations(deps.db, connection.id, pendingTransformations);
  const bundle = await getConnectionBundle(deps.db, workspaceId, connection.id);
  if (!bundle) throw new ConnectorError("platform", "connection was created but could not be read back");
  return bundle;
}

/**
 * Add newly discovered streams to an existing connection. The catalog must have been refreshed
 * first (`refreshCatalog`) so available tables match the source.
 */
export async function addStreamsToConnection(
  deps: ServiceDeps,
  workspaceId: string,
  connectionRef: string,
  selections: StreamSelection[],
): Promise<{ bundle: ConnectionBundle; added: string[] }> {
  if (selections.length === 0) throw new ConnectorError("config", "select at least one stream");
  const bundle = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!bundle) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
  // A pending catalog is the freshest reviewed source view; adding a stream is an
  // explicit opt-in, while existing stream changes remain subject to policy approval.
  const catalog = bundle.connection.pending_catalog ?? bundle.connection.discovered_catalog;
  if (!catalog) {
    throw new ConnectorError("config", "refresh the source catalog before adding streams");
  }

  const existing = new Set(bundle.streams.map((row) => `${row.namespace}.${row.stream}`));
  const destinationConnector = getDestinationConnector(bundle.destination.connector);
  const seen = new Set<string>();
  const rows: NewStreamConfig[] = [];
  const pendingTransformations: Array<{
    config: NewStreamConfig;
    transformation: SetStreamTransformationInput;
  }> = [];
  for (const selection of selections) {
    const discovered = matchDiscovered(catalog, selection);
    const key = `${discovered.namespace}.${discovered.name}`;
    if (existing.has(key)) {
      throw new ConnectorError("config", `stream "${key}" is already configured on this connection`);
    }
    if (seen.has(key)) {
      throw new ConnectorError("config", `stream "${key}" is selected more than once`);
    }
    seen.add(key);
    const config = buildStreamConfig(discovered, selection, destinationConnector, key);
    if (selection.transformation) {
      await validateSelectionTransformation(deps.db, workspaceId, selection.transformation, config);
      pendingTransformations.push({ config, transformation: selection.transformation });
    }
    rows.push(config);
  }

  for (const row of rows) {
    await insertStreamConfigIfMissing(deps.db, bundle.connection.id, row);
  }
  await persistSelectionTransformations(deps.db, bundle.connection.id, pendingTransformations);
  const updated = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!updated) throw new ConnectorError("platform", "connection disappeared while adding streams");
  return { bundle: updated, added: rows.map((row) => `${row.namespace}.${row.stream}`) };
}

/**
 * Remove a stream from a connection. Destination tables and transform models are
 * left untouched; the stream's checkpoint, CDC status, and quality checks are removed.
 */
export async function removeStreamFromConnection(
  deps: ServiceDeps,
  workspaceId: string,
  connectionRef: string,
  namespace: string,
  stream: string,
): Promise<{ connectionId: string; removed: string; qualityChecks: number }> {
  const bundle = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!bundle) throw new ConnectorError("config", "connection not found");
  const row = bundle.streams.find(
    (candidate) => candidate.namespace === namespace && candidate.stream === stream,
  );
  if (!row) throw new ConnectorError("config", "stream not found on connection");
  if (bundle.streams.length <= 1) {
    throw new ConnectorError("config", "cannot remove the last stream; delete the connection instead");
  }
  const active = await deps.db.query(
    "select 1 from jobs where connection_id = $1 and status in ('pending', 'claimed', 'running') limit 1",
    [bundle.connection.id],
  );
  if (active.rows.length > 0) {
    throw new ConnectorError("config", "connection has an active job; retry after it finishes");
  }

  const qualityChecks = await deps.db.transaction(async (client) => {
    const deleted = await client.query(
      "delete from stream_configs where connection_id = $1 and namespace = $2 and stream = $3",
      [bundle.connection.id, namespace, stream],
    );
    if ((deleted.rowCount ?? 0) === 0) {
      throw new ConnectorError("config", "stream not found on connection");
    }
    await client.query("delete from states where connection_id = $1 and namespace = $2 and stream = $3", [
      bundle.connection.id,
      namespace,
      stream,
    ]);
    await client.query("delete from cdc_status where connection_id = $1 and namespace = $2 and stream = $3", [
      bundle.connection.id,
      namespace,
      stream,
    ]);
    const checks = await client.query(
      "delete from quality_checks where connection_id = $1 and namespace = $2 and stream = $3",
      [bundle.connection.id, namespace, stream],
    );
    return checks.rowCount ?? 0;
  });

  return {
    connectionId: bundle.connection.id,
    removed: `${namespace}.${stream}`,
    qualityChecks,
  };
}

export async function connectionForRun(
  deps: ServiceDeps,
  workspaceId: string,
  connectionRef: string,
): Promise<ConnectionBundle> {
  const bundle = await getConnectionBundle(deps.db, workspaceId, connectionRef);
  if (!bundle) throw new ConnectorError("config", `connection "${connectionRef}" not found`);
  return bundle;
}
