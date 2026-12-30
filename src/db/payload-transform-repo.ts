import { randomUUID } from "node:crypto";
import type { Db } from "./client.ts";
import type {
  EffectiveTransformPayloadFormat,
  TransformAttributeType,
  TransformAttributeValue,
  TransformKind,
  TransformMode,
  TransformPayloadFormat,
  TransformResponseFormat,
} from "../core/payload-transforms.ts";
import {
  DEFAULT_IDEMPOTENCY_HEADER,
  DEFAULT_TRANSFORM_BATCH_SIZE,
  DEFAULT_TRANSFORM_CONCURRENCY,
  DEFAULT_TRANSFORM_MAX_BYTES,
} from "../core/payload-transforms.ts";

export interface PayloadTransformRow {
  id: string;
  workspace_id: string;
  name: string;
  description: string | null;
  kind: TransformKind;
  url: string;
  headers: Record<string, string>;
  script_source: string | null;
  attributes: string[];
  attribute_types: Record<string, TransformAttributeType>;
  payload_format: TransformPayloadFormat;
  timeout_ms: number;
  max_attempts: number;
  max_concurrency: number;
  rate_limit_per_minute: number | null;
  idempotency_header: string;
  allow_private_network: boolean;
  enabled: boolean;
  created_by: string | null;
  created_at: Date;
  updated_at: Date;
}

export interface PayloadTransformSummary extends PayloadTransformRow {
  used_by: number;
}

export interface StreamTransformationRow {
  connection_id: string;
  namespace: string;
  stream: string;
  transform_id: string;
  mode: TransformMode;
  payload_format: EffectiveTransformPayloadFormat | null;
  response_format: TransformResponseFormat;
  response_attribute: string | null;
  attribute_values: Record<string, TransformAttributeValue>;
  batch_size: number;
  max_bytes: number;
  concurrency: number;
  created_at: Date;
  updated_at: Date;
}

export interface StreamTransformationView {
  transformId: string;
  mode: TransformMode;
  payloadFormat: EffectiveTransformPayloadFormat | null;
  responseFormat: TransformResponseFormat;
  responseAttribute: string | null;
  attributeValues: Record<string, TransformAttributeValue>;
  batchSize: number;
  maxBytes: number;
  concurrency: number;
}

export function streamTransformationView(row: StreamTransformationRow): StreamTransformationView {
  return {
    transformId: row.transform_id,
    mode: row.mode,
    payloadFormat: row.payload_format ?? null,
    responseFormat: row.response_format ?? "same",
    responseAttribute: row.response_attribute ?? null,
    attributeValues: row.attribute_values ?? {},
    batchSize: row.batch_size,
    maxBytes: row.max_bytes,
    concurrency: row.concurrency,
  };
}

export interface TransformUsage {
  connection_id: string;
  connection_name: string;
  namespace: string;
  stream: string;
  mode: TransformMode;
}

export interface CreatePayloadTransformInput {
  name: string;
  description?: string | null;
  kind?: TransformKind;
  url: string;
  headers?: Record<string, string>;
  script_source?: string | null;
  attributes: string[];
  attribute_types?: Record<string, TransformAttributeType>;
  payload_format?: TransformPayloadFormat;
  timeout_ms?: number;
  max_attempts?: number;
  max_concurrency?: number;
  rate_limit_per_minute?: number | null;
  idempotency_header?: string;
  allow_private_network?: boolean;
  enabled?: boolean;
  created_by?: string | null;
}

export interface UpdatePayloadTransformInput {
  name?: string;
  description?: string | null;
  kind?: TransformKind;
  url?: string;
  headers?: Record<string, string>;
  script_source?: string | null;
  attributes?: string[];
  attribute_types?: Record<string, TransformAttributeType>;
  payload_format?: TransformPayloadFormat;
  timeout_ms?: number;
  max_attempts?: number;
  max_concurrency?: number;
  rate_limit_per_minute?: number | null;
  idempotency_header?: string;
  allow_private_network?: boolean;
  enabled?: boolean;
}

export async function createPayloadTransform(
  db: Db,
  workspaceId: string,
  input: CreatePayloadTransformInput,
): Promise<PayloadTransformRow> {
  const row = await db.query<PayloadTransformRow>(
    `insert into payload_transforms
       (id, workspace_id, name, description, kind, url, headers, script_source, attributes,
        attribute_types, payload_format, timeout_ms, max_attempts, max_concurrency,
        rate_limit_per_minute, idempotency_header, allow_private_network, enabled, created_by)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
     returning *`,
    [
      randomUUID(),
      workspaceId,
      input.name,
      input.description ?? null,
      input.kind ?? "http",
      input.url,
      input.headers ?? {},
      input.script_source ?? null,
      JSON.stringify(input.attributes),
      JSON.stringify(input.attribute_types ?? {}),
      input.payload_format ?? "object",
      input.timeout_ms ?? 10_000,
      input.max_attempts ?? 3,
      input.max_concurrency ?? DEFAULT_TRANSFORM_CONCURRENCY,
      input.rate_limit_per_minute ?? null,
      input.idempotency_header ?? DEFAULT_IDEMPOTENCY_HEADER,
      input.allow_private_network ?? false,
      input.enabled ?? true,
      input.created_by ?? null,
    ],
  );
  return row.rows[0]!;
}

export async function listPayloadTransforms(
  db: Db,
  workspaceId: string,
): Promise<PayloadTransformSummary[]> {
  return (
    await db.query<PayloadTransformSummary>(
      `select t.*,
              (select count(*)::int from stream_transformations st where st.transform_id = t.id) as used_by
         from payload_transforms t
        where t.workspace_id = $1
        order by t.name`,
      [workspaceId],
    )
  ).rows;
}

export async function getPayloadTransform(
  db: Db,
  workspaceId: string,
  id: string,
): Promise<PayloadTransformRow | null> {
  const row = await db.query<PayloadTransformRow>(
    "select * from payload_transforms where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return row.rows[0] ?? null;
}

export async function updatePayloadTransform(
  db: Db,
  workspaceId: string,
  id: string,
  patch: UpdatePayloadTransformInput,
): Promise<PayloadTransformRow | null> {
  const sets: string[] = [];
  const params: unknown[] = [workspaceId, id];
  const add = (column: string, value: unknown): void => {
    params.push(value);
    sets.push(`${column} = $${params.length}`);
  };
  if (patch.name !== undefined) add("name", patch.name);
  if (patch.description !== undefined) add("description", patch.description);
  if (patch.kind !== undefined) add("kind", patch.kind);
  if (patch.url !== undefined) add("url", patch.url);
  if (patch.headers !== undefined) add("headers", patch.headers);
  if (patch.script_source !== undefined) add("script_source", patch.script_source);
  if (patch.attributes !== undefined) add("attributes", JSON.stringify(patch.attributes));
  if (patch.attribute_types !== undefined) add("attribute_types", JSON.stringify(patch.attribute_types));
  if (patch.payload_format !== undefined) add("payload_format", patch.payload_format);
  if (patch.timeout_ms !== undefined) add("timeout_ms", patch.timeout_ms);
  if (patch.max_attempts !== undefined) add("max_attempts", patch.max_attempts);
  if (patch.max_concurrency !== undefined) add("max_concurrency", patch.max_concurrency);
  if (patch.rate_limit_per_minute !== undefined) add("rate_limit_per_minute", patch.rate_limit_per_minute);
  if (patch.idempotency_header !== undefined) add("idempotency_header", patch.idempotency_header);
  if (patch.allow_private_network !== undefined) add("allow_private_network", patch.allow_private_network);
  if (patch.enabled !== undefined) add("enabled", patch.enabled);
  if (sets.length === 0) return getPayloadTransform(db, workspaceId, id);
  const row = await db.query<PayloadTransformRow>(
    `update payload_transforms set ${sets.join(", ")}, updated_at = now()
      where workspace_id = $1 and id = $2
      returning *`,
    params,
  );
  return row.rows[0] ?? null;
}

export async function deletePayloadTransform(
  db: Db,
  workspaceId: string,
  id: string,
): Promise<boolean> {
  const result = await db.query(
    "delete from payload_transforms where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function listTransformUsage(
  db: Db,
  workspaceId: string,
  transformId: string,
): Promise<TransformUsage[]> {
  return (
    await db.query<TransformUsage>(
      `select st.connection_id, c.name as connection_name, st.namespace, st.stream, st.mode
         from stream_transformations st
         join connections c on c.id = st.connection_id
        where st.transform_id = $2 and c.workspace_id = $1
        order by c.name, st.namespace, st.stream`,
      [workspaceId, transformId],
    )
  ).rows;
}

export async function getStreamTransformation(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
): Promise<StreamTransformationRow | null> {
  const row = await db.query<StreamTransformationRow>(
    `select * from stream_transformations
      where connection_id = $1 and namespace = $2 and stream = $3`,
    [connectionId, namespace, stream],
  );
  return row.rows[0] ?? null;
}

export async function listConnectionStreamTransformations(
  db: Db,
  connectionId: string,
): Promise<StreamTransformationRow[]> {
  return (
    await db.query<StreamTransformationRow>(
      "select * from stream_transformations where connection_id = $1 order by namespace, stream",
      [connectionId],
    )
  ).rows;
}

export interface SetStreamTransformationInput {
  transformId: string;
  mode: TransformMode;
  payloadFormat?: EffectiveTransformPayloadFormat | null;
  responseFormat?: TransformResponseFormat;
  responseAttribute?: string | null;
  attributeValues: Record<string, TransformAttributeValue>;
  batchSize?: number;
  maxBytes?: number;
  concurrency?: number;
}

export async function setStreamTransformation(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
  input: SetStreamTransformationInput,
): Promise<StreamTransformationRow> {
  const attributeValues = input.attributeValues ?? {};
  const rowEntry = Object.entries(attributeValues).find(
    ([, value]) => value.source === "row" || value.source === "batch",
  );
  const hasRowPayload = rowEntry !== undefined;
  const legacyMapping: Record<string, string> = {};
  if (!hasRowPayload) {
    for (const [attribute, value] of Object.entries(attributeValues)) {
      if (value.source === "column") legacyMapping[attribute] = value.column;
    }
  }
  const row = await db.query<StreamTransformationRow>(
    `insert into stream_transformations
       (connection_id, namespace, stream, transform_id, mode, payload_format, response_format,
        response_attribute, payload_shape, payload_attribute, mapping, attribute_values, batch_size,
        max_bytes, concurrency)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
     on conflict (connection_id, namespace, stream) do update set
       transform_id = excluded.transform_id,
       mode = excluded.mode,
       payload_format = excluded.payload_format,
       response_format = excluded.response_format,
       response_attribute = excluded.response_attribute,
       payload_shape = excluded.payload_shape,
       payload_attribute = excluded.payload_attribute,
       mapping = excluded.mapping,
       attribute_values = excluded.attribute_values,
       batch_size = excluded.batch_size,
       max_bytes = excluded.max_bytes,
       concurrency = excluded.concurrency,
       updated_at = now()
     returning *`,
    [
      connectionId,
      namespace,
      stream,
      input.transformId,
      input.mode,
      input.payloadFormat ?? null,
      input.responseFormat ?? "same",
      input.responseAttribute ?? null,
      hasRowPayload ? "row" : "mapped",
      rowEntry?.[0] ?? null,
      JSON.stringify(legacyMapping),
      JSON.stringify(attributeValues),
      input.batchSize ?? DEFAULT_TRANSFORM_BATCH_SIZE,
      input.maxBytes ?? DEFAULT_TRANSFORM_MAX_BYTES,
      input.concurrency ?? DEFAULT_TRANSFORM_CONCURRENCY,
    ],
  );
  return row.rows[0]!;
}

export async function clearStreamTransformation(
  db: Db,
  connectionId: string,
  namespace: string,
  stream: string,
): Promise<void> {
  await db.query(
    "delete from stream_transformations where connection_id = $1 and namespace = $2 and stream = $3",
    [connectionId, namespace, stream],
  );
}

