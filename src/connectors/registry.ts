import type { Db } from "../db/client.ts";
import type { Connector, ConnectorSpec, DestinationConnector, SourceConnector } from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";
import { parseManifest } from "../cdk/manifest.ts";
import { buildDeclarativeSource } from "../cdk/declarative.ts";
import { destinationPostgres } from "./destination-postgres.ts";
import { destinationBigQuery } from "./destination-bigquery.ts";
import { destinationGcs } from "./destination-gcs.ts";
import { destinationMysql } from "./destination-mysql.ts";
import { destinationS3 } from "./destination-s3.ts";
import { sourceBigQuery } from "./source-bigquery.ts";
import { sourceHttp } from "./source-http.ts";
import { sourceMysql } from "./source-mysql.ts";
import { sourceMysqlCdc } from "./source-mysql-cdc.ts";
import { sourcePostgres } from "./source-postgres.ts";
import { sourcePostgresCdc } from "./source-postgres-cdc.ts";
import { sourceSinger } from "./source-singer.ts";
import { sourceTypeform } from "./source-typeform.ts";
import { listCustomConnectorDefs, type ConnectorDefRow } from "./custom.ts";

const CONNECTORS: Record<string, Connector> = {
  [sourcePostgres.spec.name]: sourcePostgres,
  [sourcePostgresCdc.spec.name]: sourcePostgresCdc,
  [sourceMysql.spec.name]: sourceMysql,
  [sourceMysqlCdc.spec.name]: sourceMysqlCdc,
  [sourceBigQuery.spec.name]: sourceBigQuery,
  [sourceHttp.spec.name]: sourceHttp,
  [sourceSinger.spec.name]: sourceSinger,
  [sourceTypeform.spec.name]: sourceTypeform,
  [destinationPostgres.spec.name]: destinationPostgres,
  [destinationBigQuery.spec.name]: destinationBigQuery,
  [destinationMysql.spec.name]: destinationMysql,
  [destinationS3.spec.name]: destinationS3,
  [destinationGcs.spec.name]: destinationGcs,
};

const customCache = new Map<string, { key: string; connector: SourceConnector }>();

export function getConnector(name: string): Connector {
  const connector = CONNECTORS[name];
  if (!connector) {
    throw new ConnectorError(
      "config",
      `unknown connector "${name}" (available: ${Object.keys(CONNECTORS).join(", ")})`,
    );
  }
  return connector;
}

export function getSourceConnector(name: string): SourceConnector {
  const connector = getConnector(name);
  if (connector.spec.actorType !== "source") {
    throw new ConnectorError("config", `"${name}" is not a source connector`);
  }
  // Checked above; the spec literal is not narrowed by the union.
  const source = connector as SourceConnector;
  return source;
}

export function getDestinationConnector(name: string): DestinationConnector {
  const connector = getConnector(name);
  if (connector.spec.actorType !== "destination") {
    throw new ConnectorError("config", `"${name}" is not a destination connector`);
  }
  const destination = connector as DestinationConnector;
  return destination;
}

/** Resolve a built-in or a DB-backed declarative connector. */
export async function resolveSourceConnector(db: Db, name: string): Promise<SourceConnector> {
  if (CONNECTORS[name]) return getSourceConnector(name);

  const row = await db.query<ConnectorDefRow>(
    "select * from connector_defs where name = $1 and actor_type = 'source' and manifest is not null",
    [name],
  );
  const definition = row.rows[0];
  if (!definition) throw new ConnectorError("config", `unknown source connector "${name}"`);

  const cacheKey = `${definition.version}:${new Date(definition.updated_at).getTime()}`;
  const cached = customCache.get(name);
  if (cached && cached.key === cacheKey) return cached.connector;

  const manifest = parseManifest(definition.manifest);
  const connector = buildDeclarativeSource(manifest);
  customCache.set(name, { key: cacheKey, connector });
  return connector;
}

export function invalidateConnectorCache(name: string): void {
  customCache.delete(name);
}

export function listConnectorSpecs(): ConnectorSpec[] {
  return Object.values(CONNECTORS).map((connector) => connector.spec);
}

export async function listAllConnectorSpecs(db: Db): Promise<ConnectorSpec[]> {
  const custom = await listCustomConnectorDefs(db);
  return [...listConnectorSpecs(), ...custom.map((row) => row.spec)].sort((a, b) => a.name.localeCompare(b.name));
}

export async function findConnectorSpec(db: Db, name: string): Promise<ConnectorSpec | null> {
  const builtin = CONNECTORS[name];
  if (builtin) return builtin.spec;
  const row = await db.query<ConnectorDefRow>("select * from connector_defs where name = $1", [name]);
  return row.rows[0]?.spec ?? null;
}

export function listSources(): SourceConnector[] {
  return Object.values(CONNECTORS).filter(
    (connector): connector is SourceConnector => connector.spec.actorType === "source",
  );
}

export function listDestinations(): DestinationConnector[] {
  return Object.values(CONNECTORS).filter(
    (connector): connector is DestinationConnector => connector.spec.actorType === "destination",
  );
}
