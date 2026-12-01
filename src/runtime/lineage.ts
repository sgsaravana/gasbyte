import type { Db } from "../db/client.ts";
import type { DestinationRow, SourceRow } from "../db/repo.ts";
import { getConnectionBundle, listConnections, listDestinations, listSources } from "../db/repo.ts";
import { listTransformModels } from "../db/transform-repo.ts";
import type { JsonObject } from "../core/types.ts";
import { destinationTableName } from "../connectors/destination-postgres.ts";
import { destinationTableName as bigQueryTableName } from "../connectors/destination-bigquery.ts";
import { destinationTableName as mysqlTableName } from "../connectors/destination-mysql.ts";

function tableForDestination(
  destination: DestinationRow,
  config: JsonObject,
  stream: string,
): { schema: string; table: string } {
  if (destination.connector === "destination-bigquery") return bigQueryTableName(config, stream);
  if (destination.connector === "destination-mysql") return mysqlTableName(config, stream);
  return destinationTableName(config, stream);
}

export interface LineageNode {
  id: string;
  type: "source" | "destination" | "stream" | "dataset" | "transform";
  label: string;
  connection_id?: string;
  stream?: string;
}

export interface LineageEdge {
  from: string;
  to: string;
  kind: "source_to_stream" | "stream_to_dataset" | "dataset_to_transform" | "transform_to_transform";
}

export interface LineageGraph {
  nodes: LineageNode[];
  edges: LineageEdge[];
}

function datasetNodeId(destinationId: string, schema: string, table: string): string {
  return `dataset:${destinationId}:${schema}.${table}`;
}

export async function buildLineageGraph(db: Db, workspaceId: string): Promise<LineageGraph> {
  const [sources, destinations, connections] = await Promise.all([
    listSources(db, workspaceId),
    listDestinations(db, workspaceId),
    listConnections(db, workspaceId),
  ]);
  const nodes = new Map<string, LineageNode>();
  const edges = new Map<string, LineageEdge>();
  const addNode = (node: LineageNode): void => {
    nodes.set(node.id, node);
  };
  const addEdge = (edge: LineageEdge): void => {
    edges.set(`${edge.from}->${edge.to}:${edge.kind}`, edge);
  };

  for (const source of sources) {
    addNode({ id: `source:${source.id}`, type: "source", label: source.name });
  }
  for (const destination of destinations) {
    addNode({ id: `destination:${destination.id}`, type: "destination", label: destination.name });
  }

  for (const connection of connections) {
    const bundle = await getConnectionBundle(db, workspaceId, connection.id);
    if (!bundle) continue;
    const destination = bundle.destination;
    const transforms = await listTransformModels(db, workspaceId, connection.id);
    const datasetIds: string[] = [];

    for (const stream of bundle.streams) {
      const streamId = `stream:${connection.id}:${stream.namespace}.${stream.stream}`;
      addNode({
        id: streamId,
        type: "stream",
        label: `${stream.namespace}.${stream.stream}`,
        connection_id: connection.id,
        stream: stream.stream,
      });
      addEdge({ from: `source:${connection.source_id}`, to: streamId, kind: "source_to_stream" });

      try {
        const table = tableForDestination(destination, destination.config as JsonObject, stream.stream);
        const datasetId = datasetNodeId(destination.id, table.schema, table.table);
        datasetIds.push(datasetId);
        addNode({
          id: datasetId,
          type: "dataset",
          label: `${table.schema}.${table.table}`,
          connection_id: connection.id,
          stream: stream.stream,
        });
        addEdge({ from: streamId, to: datasetId, kind: "stream_to_dataset" });
      } catch {
        // A non-Postgres destination has no SQL-addressable dataset in this build.
      }
    }

    for (const model of transforms) {
      const transformId = `transform:${connection.id}:${model.name}`;
      addNode({
        id: transformId,
        type: "transform",
        label: model.name,
        connection_id: connection.id,
      });
      for (const dependency of model.depends_on) {
        addEdge({
          from: `transform:${connection.id}:${dependency}`,
          to: transformId,
          kind: "transform_to_transform",
        });
      }
      if (model.depends_on.length === 0) {
        for (const datasetId of datasetIds) {
          addEdge({ from: datasetId, to: transformId, kind: "dataset_to_transform" });
        }
      }
    }
  }

  return {
    nodes: [...nodes.values()],
    edges: [...edges.values()],
  };
}

export interface OpenLineageDataset {
  namespace: string;
  name: string;
}

export interface OpenLineageInput {
  runId: string;
  jobName: string;
  inputs: OpenLineageDataset[];
  outputs: OpenLineageDataset[];
}

/**
 * Emit one OpenLineage COMPLETE event. Disabled unless GASBYTE_OPENLINEAGE_URL is set.
 * Delivery is best-effort and time-bounded; lineage must never fail a sync.
 */
export async function emitOpenLineage(
  input: OpenLineageInput,
  options: { url?: string; token?: string; timeoutMs?: number } = {},
): Promise<boolean> {
  const configured = options.url ?? process.env.GASBYTE_OPENLINEAGE_URL;
  if (!configured) return false;
  const url = configured.endsWith("/api/v1/lineage") ? configured : `${configured.replace(/\/$/, "")}/api/v1/lineage`;
  const token = options.token ?? process.env.GASBYTE_OPENLINEAGE_TOKEN;
  const body = JSON.stringify({
    eventType: "COMPLETE",
    eventTime: new Date().toISOString(),
    producer: "https://github.com/gasbyte/gasbyte",
    schemaURL: "https://openlineage.io/spec/1-0-5/OpenLineage.json#/$defs/RunEvent",
    run: { runId: input.runId },
    job: { namespace: "gasbyte", name: input.jobName },
    inputs: input.inputs,
    outputs: input.outputs,
  });
  try {
    const response = await fetch(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body,
      signal: AbortSignal.timeout(options.timeoutMs ?? 2_000),
    });
    return response.ok;
  } catch {
    return false;
  }
}

export function lineageDatasets(
  source: SourceRow,
  destination: DestinationRow,
  destinationConfig: JsonObject,
  streams: Array<{ namespace: string; stream: string }>,
): { inputs: OpenLineageDataset[]; outputs: OpenLineageDataset[] } {
  const inputs = streams.map((stream) => ({
    namespace: `postgres://${source.name}`,
    name: `${stream.namespace}.${stream.stream}`,
  }));
  const outputs = streams.flatMap((stream) => {
    try {
      const table = tableForDestination(destination, destinationConfig, stream.stream);
      const namespace =
        destination.connector === "destination-bigquery"
          ? `bigquery://${String(destinationConfig.project_id ?? destination.name)}`
          : destination.connector === "destination-mysql"
            ? `mysql://${destination.name}`
            : `postgres://${destination.name}`;
      return [{ namespace, name: `${table.schema}.${table.table}` }];
    } catch {
      return [];
    }
  });
  return { inputs, outputs };
}
